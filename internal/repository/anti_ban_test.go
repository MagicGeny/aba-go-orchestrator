package repository

import (
	"context"
	"encoding/json"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MagicGeny/aba-go-orchestrator/internal/domain"
	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/postgres"
	_ "github.com/golang-migrate/migrate/v4/source/file"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func testDBURL() string {
	if u := os.Getenv("DATABASE_URL"); u != "" {
		return u
	}
	return "postgres://postgres:postgres@localhost:5433/aba_orchestrator?sslmode=disable"
}

func setupTestDB(t *testing.T) (*PostgresRepository, func()) {
	t.Helper()
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, testDBURL())
	if err != nil {
		t.Skipf("cannot connect to test database: %v", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		t.Skipf("cannot ping test database: %v", err)
	}

	m, err := migrate.New("file://../../db/migrations", testDBURL())
	if err != nil {
		pool.Close()
		t.Skipf("cannot init migrations: %v", err)
	}
	if err := m.Up(); err != nil && err != migrate.ErrNoChange {
		pool.Close()
		t.Fatalf("cannot run migrations: %v", err)
	}
	m.Close()

	truncateAll(t, ctx, pool)
	repo := NewPostgresRepository(pool)
	cleanup := func() {
		truncateAll(t, ctx, pool)
		pool.Close()
	}
	return repo, cleanup
}

var allTables = []string{
	"campaign_replies", "outbox_messages", "campaign_targets",
	"campaigns", "tenant_account_daily_usage", "tenant_accounts",
	"tenants", "tenant_daily_quotas", "chat_phone_mappings",
	"admin_chat_phone_mappings", "tenant_blocked_recipients",
}

func truncateAll(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	for _, tbl := range allTables {
		if _, err := pool.Exec(ctx, "TRUNCATE "+tbl+" CASCADE"); err != nil {
			t.Fatalf("truncate %s: %v", tbl, err)
		}
	}
}

func seedTenantAndAccount(t *testing.T, ctx context.Context, pool *pgxpool.Pool, dailyLimit int) (tenantID, accountID uuid.UUID) {
	t.Helper()
	tenantID, accountID = uuid.New(), uuid.New()
	if _, err := pool.Exec(ctx, `INSERT INTO tenants (id, name, type, admin_phone, admin_messenger) VALUES ($1,'T','generic','79000000000','max')`, tenantID); err != nil {
		t.Fatalf("insert tenant: %v", err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO tenant_accounts (id, tenant_id, account_key, status, daily_limit) VALUES ($1,$2,'acc','active',$3)`, accountID, tenantID, dailyLimit); err != nil {
		t.Fatalf("insert account: %v", err)
	}
	return tenantID, accountID
}

func seedProcessingCampaign(t *testing.T, ctx context.Context, pool *pgxpool.Pool, campaignID, tenantID uuid.UUID) {
	t.Helper()
	if _, err := pool.Exec(ctx, `INSERT INTO campaigns (id, tenant_id, name, message_template, status, original_excel_name, total_count, deleted) VALUES ($1,$2,'C','hi','processing','t.xlsx',1,FALSE)`, campaignID, tenantID); err != nil {
		t.Fatalf("insert campaign: %v", err)
	}
}

func seedTarget(t *testing.T, ctx context.Context, pool *pgxpool.Pool, targetID, campaignID, tenantID uuid.UUID, status string, attemptCount int, nextAttemptAt *time.Time) {
	t.Helper()
	if _, err := pool.Exec(ctx, `INSERT INTO campaign_targets (id, campaign_id, tenant_id, client_name, phone_normalized, excel_row_index, status, messenger_type, attempt_count, next_attempt_at) VALUES ($1,$2,$3,'Cl','99900000001',0,$4,'MAX',$5,$6)`,
		targetID, campaignID, tenantID, status, attemptCount, nextAttemptAt); err != nil {
		t.Fatalf("insert target: %v", err)
	}
}

func countOutbox(t *testing.T, ctx context.Context, pool *pgxpool.Pool, targetID uuid.UUID) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbox_messages WHERE payload->>'task_id' = $1`, targetID.String()).Scan(&n); err != nil {
		t.Fatalf("count outbox: %v", err)
	}
	return n
}

func getAttemptCount(t *testing.T, ctx context.Context, pool *pgxpool.Pool, targetID uuid.UUID) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(ctx, `SELECT COALESCE(attempt_count,0) FROM campaign_targets WHERE id=$1`, targetID).Scan(&n); err != nil {
		t.Fatalf("get attempt_count: %v", err)
	}
	return n
}

func getTargetStatus(t *testing.T, ctx context.Context, pool *pgxpool.Pool, targetID uuid.UUID) string {
	t.Helper()
	var s string
	if err := pool.QueryRow(ctx, `SELECT status FROM campaign_targets WHERE id=$1`, targetID).Scan(&s); err != nil {
		t.Fatalf("get status: %v", err)
	}
	return s
}

func getAccountUsage(t *testing.T, ctx context.Context, pool *pgxpool.Pool, accountID uuid.UUID, date string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(ctx, `SELECT used_count FROM tenant_account_daily_usage WHERE tenant_account_id=$1 AND usage_date=$2::date`, accountID, date).Scan(&n); err != nil {
		t.Fatalf("get usage: %v", err)
	}
	return n
}

func markOutboxProcessed(t *testing.T, ctx context.Context, pool *pgxpool.Pool, targetID uuid.UUID) {
	t.Helper()
	if _, err := pool.Exec(ctx, `UPDATE outbox_messages SET status='processed', processed_at=NOW() WHERE payload->>'task_id'=$1`, targetID.String()); err != nil {
		t.Fatalf("mark processed: %v", err)
	}
}

// ── A. New pending target produces exactly one outbox ──
func mustPayload(t *testing.T, targetID, campaignID, tenantID, accountID uuid.UUID) []byte {
	t.Helper()
	p, err := json.Marshal(domain.SendTaskPayload{
		TaskID: targetID.String(), CampaignID: campaignID.String(),
		TenantID: tenantID.String(), TenantAccountID: accountID.String(),
		AccountID: accountID.String(), Messenger: "max", Phone: "99900000001", MessageText: "test",
	})
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	return p
}

func TestAssignAccountAndEnqueueTarget_NewPendingProducesOneOutbox(t *testing.T) {
	repo, cleanup := setupTestDB(t)
	defer cleanup()
	ctx := context.Background()

	tenantID, accountID := seedTenantAndAccount(t, ctx, repo.pool, 100)
	campaignID, targetID := uuid.New(), uuid.New()
	seedProcessingCampaign(t, ctx, repo.pool, campaignID, tenantID)
	seedTarget(t, ctx, repo.pool, targetID, campaignID, tenantID, "pending", 0, nil)

	payload := mustPayload(t, targetID, campaignID, tenantID, accountID)
	dosed, err := repo.AssignAccountAndEnqueueTarget(ctx, targetID, tenantID, accountID, "message.send", payload, time.Now().UTC())
	if err != nil {
		t.Fatalf("AssignAccountAndEnqueueTarget: %v", err)
	}
	if !dosed {
		t.Fatal("expected dosed=true for new pending target")
	}
	if got := countOutbox(t, ctx, repo.pool, targetID); got != 1 {
		t.Fatalf("expected 1 outbox, got %d", got)
	}
	if got := getAttemptCount(t, ctx, repo.pool, targetID); got != 1 {
		t.Fatalf("expected attempt_count=1, got %d", got)
	}
	usageDate := time.Now().UTC().Format("2006-01-02")
	if got := getAccountUsage(t, ctx, repo.pool, accountID, usageDate); got != 1 {
		t.Fatalf("expected usage=1, got %d", got)
	}
}

// ── B. After outbox processed, target is NOT re-dosed ──
func TestAssignAccountAndEnqueueTarget_ProcessedOutboxDoesNotReDose(t *testing.T) {
	repo, cleanup := setupTestDB(t)
	defer cleanup()
	ctx := context.Background()

	tenantID, accountID := seedTenantAndAccount(t, ctx, repo.pool, 100)
	campaignID, targetID := uuid.New(), uuid.New()
	seedProcessingCampaign(t, ctx, repo.pool, campaignID, tenantID)
	seedTarget(t, ctx, repo.pool, targetID, campaignID, tenantID, "pending", 0, nil)

	payload := mustPayload(t, targetID, campaignID, tenantID, accountID)
	if _, err := repo.AssignAccountAndEnqueueTarget(ctx, targetID, tenantID, accountID, "message.send", payload, time.Now().UTC()); err != nil {
		t.Fatalf("first dose: %v", err)
	}

	// Simulate RabbitMQ publish completing → outbox becomes processed.
	markOutboxProcessed(t, ctx, repo.pool, targetID)

	// Target is still status='pending' with attempt_count=1 — must NOT be re-dosed.
	dosed, err := repo.AssignAccountAndEnqueueTarget(ctx, targetID, tenantID, accountID, "message.send", payload, time.Now().UTC())
	if err != nil {
		t.Fatalf("second dose: %v", err)
	}
	if dosed {
		t.Fatal("expected dosed=false after processed outbox")
	}
	if got := countOutbox(t, ctx, repo.pool, targetID); got != 1 {
		t.Fatalf("expected still 1 outbox, got %d", got)
	}
	if got := getAttemptCount(t, ctx, repo.pool, targetID); got != 1 {
		t.Fatalf("expected attempt_count=1, got %d", got)
	}

	// getNextPendingTarget must also not return it.
	target, err := repo.getNextPendingTarget(ctx, tenantID, false)
	if err != nil {
		t.Fatalf("getNextPendingTarget: %v", err)
	}
	if target != nil {
		t.Fatalf("expected no pending target, got target=%s attempt_count=%d", target.TargetID, target.AttemptCount)
	}
}

// ── C. Due retry_pending target produces exactly one new outbox ──
func TestAssignAccountAndEnqueueTarget_DueRetryProducesOneOutbox(t *testing.T) {
	repo, cleanup := setupTestDB(t)
	defer cleanup()
	ctx := context.Background()

	tenantID, accountID := seedTenantAndAccount(t, ctx, repo.pool, 100)
	campaignID, targetID := uuid.New(), uuid.New()
	seedProcessingCampaign(t, ctx, repo.pool, campaignID, tenantID)

	past := time.Now().UTC().Add(-time.Minute)
	seedTarget(t, ctx, repo.pool, targetID, campaignID, tenantID, "retry_pending", 1, &past)

	payload := mustPayload(t, targetID, campaignID, tenantID, accountID)
	dosed, err := repo.AssignAccountAndEnqueueTarget(ctx, targetID, tenantID, accountID, "message.send", payload, time.Now().UTC())
	if err != nil {
		t.Fatalf("AssignAccountAndEnqueueTarget: %v", err)
	}
	if !dosed {
		t.Fatal("expected dosed=true for due retry target")
	}
	if got := countOutbox(t, ctx, repo.pool, targetID); got != 1 {
		t.Fatalf("expected 1 outbox, got %d", got)
	}
	if got := getAttemptCount(t, ctx, repo.pool, targetID); got != 2 {
		t.Fatalf("expected attempt_count=2, got %d", got)
	}
	if got := getTargetStatus(t, ctx, repo.pool, targetID); got != "pending" {
		t.Fatalf("expected status=pending, got %s", got)
	}
}

// ── D/E/F. Two concurrent calls → exactly one outbox, one slot consumed ──
func TestAssignAccountAndEnqueueTarget_ConcurrentCallsOneOutbox(t *testing.T) {
	repo, cleanup := setupTestDB(t)
	defer cleanup()
	ctx := context.Background()

	tenantID, accountID := seedTenantAndAccount(t, ctx, repo.pool, 100)
	campaignID, targetID := uuid.New(), uuid.New()
	seedProcessingCampaign(t, ctx, repo.pool, campaignID, tenantID)
	seedTarget(t, ctx, repo.pool, targetID, campaignID, tenantID, "pending", 0, nil)

	payload := mustPayload(t, targetID, campaignID, tenantID, accountID)

	var successes, nonEligible, failures int32
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			dosed, err := repo.AssignAccountAndEnqueueTarget(ctx, targetID, tenantID, accountID, "message.send", payload, time.Now().UTC())
			if err != nil {
				atomic.AddInt32(&failures, 1)
				return
			}
			if dosed {
				atomic.AddInt32(&successes, 1)
			} else {
				atomic.AddInt32(&nonEligible, 1)
			}
		}()
	}
	wg.Wait()

	if got := atomic.LoadInt32(&failures); got != 0 {
		t.Fatalf("expected 0 errors, got %d", got)
	}
	if got := atomic.LoadInt32(&successes); got != 1 {
		t.Fatalf("expected exactly 1 success, got %d", got)
	}
	if got := atomic.LoadInt32(&nonEligible); got != 1 {
		t.Fatalf("expected exactly 1 not-eligible, got %d", got)
	}
	// E. attempt_count incremented exactly once
	if got := getAttemptCount(t, ctx, repo.pool, targetID); got != 1 {
		t.Fatalf("expected attempt_count=1, got %d", got)
	}
	// F. usage incremented exactly once
	usageDate := time.Now().UTC().Format("2006-01-02")
	if got := getAccountUsage(t, ctx, repo.pool, accountID, usageDate); got != 1 {
		t.Fatalf("expected usage=1, got %d", got)
	}
	// Exactly one outbox
	if got := countOutbox(t, ctx, repo.pool, targetID); got != 1 {
		t.Fatalf("expected 1 outbox, got %d", got)
	}
}

// ── G. Delivered target cannot be dosed again ──
func TestAssignAccountAndEnqueueTarget_DeliveredNotDosed(t *testing.T) {
	repo, cleanup := setupTestDB(t)
	defer cleanup()
	ctx := context.Background()

	tenantID, accountID := seedTenantAndAccount(t, ctx, repo.pool, 100)
	campaignID, targetID := uuid.New(), uuid.New()
	seedProcessingCampaign(t, ctx, repo.pool, campaignID, tenantID)
	seedTarget(t, ctx, repo.pool, targetID, campaignID, tenantID, "delivered", 1, nil)

	payload := mustPayload(t, targetID, campaignID, tenantID, accountID)
	dosed, err := repo.AssignAccountAndEnqueueTarget(ctx, targetID, tenantID, accountID, "message.send", payload, time.Now().UTC())
	if err != nil {
		t.Fatalf("AssignAccountAndEnqueueTarget: %v", err)
	}
	if dosed {
		t.Fatal("expected dosed=false for delivered target")
	}
	if got := countOutbox(t, ctx, repo.pool, targetID); got != 0 {
		t.Fatalf("expected 0 outbox, got %d", got)
	}
}
