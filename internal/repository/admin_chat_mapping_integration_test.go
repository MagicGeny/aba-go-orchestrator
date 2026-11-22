package repository

import (
	"context"
	"errors"
	"testing"

	"github.com/MagicGeny/aba-go-orchestrator/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Values from the reported production bug: the tenant admin phone was also a
// campaign target phone.
const (
	adminPhoneReported   = "79601701985"
	adminPhoneNormalized = "9601701985"
)

func seedAccountForTenant(t *testing.T, ctx context.Context, pool *pgxpool.Pool, tenantID uuid.UUID, accountKey string) uuid.UUID {
	t.Helper()
	accountID := uuid.New()
	if _, err := pool.Exec(ctx, `INSERT INTO tenant_accounts (id, tenant_id, account_key, status, daily_limit) VALUES ($1,$2,$3,'active',100)`, accountID, tenantID, accountKey); err != nil {
		t.Fatalf("insert account %s: %v", accountKey, err)
	}
	return accountID
}

func setTenantAdminPhone(t *testing.T, ctx context.Context, pool *pgxpool.Pool, tenantID uuid.UUID, phone string) {
	t.Helper()
	if _, err := pool.Exec(ctx, `UPDATE tenants SET admin_phone = $1 WHERE id = $2`, phone, tenantID); err != nil {
		t.Fatalf("update tenant admin phone: %v", err)
	}
}

func seedTargetWithPhone(t *testing.T, ctx context.Context, pool *pgxpool.Pool, targetID, campaignID, tenantID, accountID uuid.UUID, phone, status string) {
	t.Helper()
	if _, err := pool.Exec(ctx, `
		INSERT INTO campaign_targets (id, campaign_id, tenant_id, tenant_account_id, client_name, phone_normalized, excel_row_index, status, messenger_type)
		VALUES ($1,$2,$3,$4,'Cl',$5,0,$6,'MAX')
	`, targetID, campaignID, tenantID, accountID, phone, status); err != nil {
		t.Fatalf("insert target: %v", err)
	}
}

func countAdminChatMappings(t *testing.T, ctx context.Context, pool *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM admin_chat_phone_mappings`).Scan(&n); err != nil {
		t.Fatalf("count admin chat mappings: %v", err)
	}
	return n
}

// Requirement 1: a campaign target whose phone equals tenants.admin_phone creates
// only a campaign mapping in chat_phone_mappings and never interferes with the
// admin mapping lookup (the reported production bug).
func TestCampaignTargetEqualToAdminPhoneDoesNotPolluteAdminMappings(t *testing.T) {
	repo, cleanup := setupTestDB(t)
	defer cleanup()
	ctx := context.Background()

	tenantID, accountID := seedTenantAndAccount(t, ctx, repo.pool, 100)
	setTenantAdminPhone(t, ctx, repo.pool, tenantID, adminPhoneReported)

	campaignID, targetID := uuid.New(), uuid.New()
	seedProcessingCampaign(t, ctx, repo.pool, campaignID, tenantID)
	seedTargetWithPhone(t, ctx, repo.pool, targetID, campaignID, tenantID, accountID, adminPhoneNormalized, "sent")

	// Exactly what ResultConsumer does for a campaign send result.
	if err := repo.UpsertChatPhoneMapping(ctx, &domain.ChatPhoneMapping{
		ChatID:           "103060213",
		CampaignID:       campaignID,
		CampaignTargetID: targetID,
		PhoneNormalized:  adminPhoneNormalized,
	}); err != nil {
		t.Fatalf("UpsertChatPhoneMapping: %v", err)
	}

	// The campaign/customer mapping keeps its own semantics.
	campaignMapping, err := repo.GetChatPhoneMappingByPhone(ctx, tenantID, adminPhoneNormalized, "MAX")
	if err != nil {
		t.Fatalf("GetChatPhoneMappingByPhone: %v", err)
	}
	if campaignMapping.ChatID != "103060213" || campaignMapping.CampaignTargetID != targetID {
		t.Fatalf("campaign mapping = %#v", campaignMapping)
	}

	// The account-scoped admin lookup must NOT resolve the campaign mapping.
	if _, err := repo.GetAdminChatPhoneMappingByPhone(ctx, tenantID, accountID, adminPhoneNormalized, "MAX"); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("admin lookup must not resolve the campaign mapping, got err=%v", err)
	}
	if got := countAdminChatMappings(t, ctx, repo.pool); got != 0 {
		t.Fatalf("expected 0 admin chat mappings, got %d", got)
	}
}

// Requirements 2, 8 and 9: the same admin phone is mapped per sender account;
// the first successful notification stores the chat_id for that account only and
// the same phone then resolves separately for another account.
func TestAdminChatMappingIsScopedToSenderAccount(t *testing.T) {
	repo, cleanup := setupTestDB(t)
	defer cleanup()
	ctx := context.Background()

	tenantID, accountA := seedTenantAndAccount(t, ctx, repo.pool, 100)
	accountB := seedAccountForTenant(t, ctx, repo.pool, tenantID, "acc-b")

	// Account A notified the admin by phone; its worker reported chat-A1.
	if err := repo.UpsertAdminChatMapping(ctx, "chat-A1", tenantID, accountA, adminPhoneReported, "MAX"); err != nil {
		t.Fatalf("upsert admin mapping A: %v", err)
	}
	// A later success for the same phone updates the same account-scoped row.
	if err := repo.UpsertAdminChatMapping(ctx, "chat-A2", tenantID, accountA, adminPhoneReported, "MAX"); err != nil {
		t.Fatalf("re-upsert admin mapping A: %v", err)
	}

	mappingA, err := repo.GetAdminChatPhoneMappingByPhone(ctx, tenantID, accountA, adminPhoneNormalized, "MAX")
	if err != nil {
		t.Fatalf("lookup A: %v", err)
	}
	if mappingA.ChatID != "chat-A2" || mappingA.TenantAccountID != accountA || mappingA.PhoneNormalized != adminPhoneNormalized {
		t.Fatalf("mapping A = %#v", mappingA)
	}

	// Account B must not inherit account A's chat for the same phone.
	if _, err := repo.GetAdminChatPhoneMappingByPhone(ctx, tenantID, accountB, adminPhoneNormalized, "MAX"); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("account B must not see account A's mapping, err=%v", err)
	}

	// Account B can then hold the same admin phone with a different chat_id.
	if err := repo.UpsertAdminChatMapping(ctx, "chat-B1", tenantID, accountB, adminPhoneReported, "MAX"); err != nil {
		t.Fatalf("upsert admin mapping B: %v", err)
	}
	mappingB, err := repo.GetAdminChatPhoneMappingByPhone(ctx, tenantID, accountB, adminPhoneNormalized, "MAX")
	if err != nil {
		t.Fatalf("lookup B: %v", err)
	}
	if mappingB.ChatID != "chat-B1" || mappingB.TenantAccountID != accountB {
		t.Fatalf("mapping B = %#v", mappingB)
	}
	// B's mapping must not disturb A's.
	mappingAAgain, err := repo.GetAdminChatPhoneMappingByPhone(ctx, tenantID, accountA, adminPhoneNormalized, "MAX")
	if err != nil {
		t.Fatalf("re-lookup A: %v", err)
	}
	if mappingAAgain.ChatID != "chat-A2" {
		t.Fatalf("account A mapping changed: %#v", mappingAAgain)
	}
	if got := countAdminChatMappings(t, ctx, repo.pool); got != 2 {
		t.Fatalf("expected 2 account-scoped admin mappings, got %d", got)
	}

	// No arbitrary account fallback: an empty account is rejected on both paths.
	if err := repo.UpsertAdminChatMapping(ctx, "chat-X", tenantID, uuid.Nil, adminPhoneReported, "MAX"); err == nil {
		t.Fatal("upsert with tenant_account_id=uuid.Nil must fail instead of guessing an account")
	}
	if _, err := repo.GetAdminChatPhoneMappingByPhone(ctx, tenantID, uuid.Nil, adminPhoneNormalized, "MAX"); err == nil {
		t.Fatal("lookup with tenant_account_id=uuid.Nil must fail")
	}
}

// Requirement 10: existing campaign/customer chat_phone_mappings behaviour stays
// unchanged and admin data never leaks into it.
func TestCampaignChatPhoneMappingsBehaviourUnchanged(t *testing.T) {
	repo, cleanup := setupTestDB(t)
	defer cleanup()
	ctx := context.Background()

	tenantID, accountID := seedTenantAndAccount(t, ctx, repo.pool, 100)
	campaignID, targetID := uuid.New(), uuid.New()
	seedProcessingCampaign(t, ctx, repo.pool, campaignID, tenantID)
	seedTargetWithPhone(t, ctx, repo.pool, targetID, campaignID, tenantID, accountID, "99900000042", "sent")

	if err := repo.UpsertChatPhoneMapping(ctx, &domain.ChatPhoneMapping{
		ChatID:           "customer-chat-1",
		CampaignID:       campaignID,
		CampaignTargetID: targetID,
		PhoneNormalized:  "99900000042",
	}); err != nil {
		t.Fatalf("UpsertChatPhoneMapping: %v", err)
	}

	byChatID, err := repo.GetChatPhoneMappingByChatID(ctx, "customer-chat-1")
	if err != nil {
		t.Fatalf("GetChatPhoneMappingByChatID: %v", err)
	}
	if byChatID.CampaignID != campaignID || byChatID.CampaignTargetID != targetID || byChatID.TenantID != tenantID {
		t.Fatalf("mapping by chat_id = %#v", byChatID)
	}
	if byChatID.TenantAccountID != accountID {
		t.Fatalf("campaign mapping account = %s, want %s", byChatID.TenantAccountID, accountID)
	}

	byPhone, err := repo.GetChatPhoneMappingByPhone(ctx, tenantID, "99900000042", "MAX")
	if err != nil {
		t.Fatalf("GetChatPhoneMappingByPhone: %v", err)
	}
	if byPhone.ChatID != "customer-chat-1" {
		t.Fatalf("mapping by phone = %#v", byPhone)
	}

	// A repeated report for the same chat keeps a single row (no duplicates).
	if err := repo.UpsertChatPhoneMapping(ctx, &domain.ChatPhoneMapping{
		ChatID:           "customer-chat-1",
		CampaignID:       campaignID,
		CampaignTargetID: targetID,
		PhoneNormalized:  "99900000042",
	}); err != nil {
		t.Fatalf("re-upsert chat mapping: %v", err)
	}
	var rows int
	if err := repo.pool.QueryRow(ctx, `SELECT COUNT(*) FROM chat_phone_mappings WHERE chat_id = 'customer-chat-1'`).Scan(&rows); err != nil {
		t.Fatalf("count chat mappings: %v", err)
	}
	if rows != 1 {
		t.Fatalf("expected 1 chat_phone_mappings row, got %d", rows)
	}

	// Campaign traffic never writes admin mappings.
	if got := countAdminChatMappings(t, ctx, repo.pool); got != 0 {
		t.Fatalf("expected 0 admin chat mappings, got %d", got)
	}
}

// The reported end-to-end failure: the deployment's tenant has the nil UUID
// (00000000-0000-0000-0000-000000000000), which the result-processing path used
// to mistake for "tenant missing". Persisting the first admin chat_id and reusing
// it for every later notification must work for such a tenant exactly like for
// any other, and must stay account-scoped.
func TestAdminChatMappingPersistsForNilUUIDTenant(t *testing.T) {
	repo, cleanup := setupTestDB(t)
	defer cleanup()
	ctx := context.Background()

	// The seeded tenant id; uuid.Nil is a real tenant id here, not a missing one.
	tenantID := uuid.Nil
	accountA, accountB := uuid.New(), uuid.New()

	if _, err := repo.pool.Exec(ctx, `INSERT INTO tenants (id, name, type, admin_phone, admin_messenger) VALUES ($1,'T','generic',$2,'max')`, tenantID, adminPhoneReported); err != nil {
		t.Fatalf("insert nil-UUID tenant: %v", err)
	}
	for _, acc := range []struct {
		id  uuid.UUID
		key string
	}{{accountA, "acc-a"}, {accountB, "acc-b"}} {
		if _, err := repo.pool.Exec(ctx, `INSERT INTO tenant_accounts (id, tenant_id, account_key, status, daily_limit) VALUES ($1,$2,$3,'active',100)`, acc.id, tenantID, acc.key); err != nil {
			t.Fatalf("insert account %s: %v", acc.key, err)
		}
	}

	// First successful admin notification of account A discovered CHAT_A.
	if err := repo.UpsertAdminChatMapping(ctx, "CHAT_A", tenantID, accountA, adminPhoneReported, "MAX"); err != nil {
		t.Fatalf("upsert admin mapping A for nil-UUID tenant: %v", err)
	}

	// A later reply from a DIFFERENT customer of account A resolves the SAME
	// mapping: the key is (tenant, account, phone, messenger), never a customer.
	mappingA, err := repo.GetAdminChatPhoneMappingByPhone(ctx, tenantID, accountA, adminPhoneNormalized, "MAX")
	if err != nil {
		t.Fatalf("lookup A: %v", err)
	}
	if mappingA.ChatID != "CHAT_A" || mappingA.TenantAccountID != accountA {
		t.Fatalf("mapping A = %#v", mappingA)
	}

	// Account B keeps its own mapping for the same admin phone.
	if err := repo.UpsertAdminChatMapping(ctx, "CHAT_B", tenantID, accountB, adminPhoneReported, "MAX"); err != nil {
		t.Fatalf("upsert admin mapping B: %v", err)
	}
	mappingB, err := repo.GetAdminChatPhoneMappingByPhone(ctx, tenantID, accountB, adminPhoneNormalized, "MAX")
	if err != nil {
		t.Fatalf("lookup B: %v", err)
	}
	if mappingB.ChatID != "CHAT_B" {
		t.Fatalf("mapping B = %#v", mappingB)
	}

	// Account A must be untouched by account B's mapping.
	mappingAAgain, err := repo.GetAdminChatPhoneMappingByPhone(ctx, tenantID, accountA, adminPhoneNormalized, "MAX")
	if err != nil {
		t.Fatalf("re-lookup A: %v", err)
	}
	if mappingAAgain.ChatID != "CHAT_A" {
		t.Fatalf("account A mapping changed: %#v", mappingAAgain)
	}
	if got := countAdminChatMappings(t, ctx, repo.pool); got != 2 {
		t.Fatalf("expected exactly 2 account-scoped admin mappings, got %d", got)
	}
}
