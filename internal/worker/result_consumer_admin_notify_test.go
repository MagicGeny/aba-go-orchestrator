package worker

import (
	"strings"
	"testing"

	"github.com/MagicGeny/aba-go-orchestrator/internal/domain"
	"github.com/google/uuid"
)

func adminReply(phone, message string) domain.ClientReplyInfo {
	return domain.ClientReplyInfo{UserPhone: phone, UserName: "Client", Message: message, Time: fixedTestTime()}
}

// Requirements 3, 4 and 5: replies are grouped by (tenant_id, tenant_account_id).
// Two accounts replying to the same tenant must produce two groups, and the
// group keys must carry the account that observed the replies.
func TestGroupRepliesByTenantAccountKeepsAccountsSeparate(t *testing.T) {
	tenantID := uuid.New()
	accountB := uuid.MustParse("76727a28-9119-485b-b1db-a5a76a8f89ba")
	accountA := uuid.MustParse("d6464dd7-8e07-4228-948c-d726f3f13e9d")

	groups := groupRepliesByTenantAccount([]observedReply{
		{TenantID: tenantID, TenantAccountID: accountB, Reply: adminReply("79601701985", "hi1")},
		{TenantID: tenantID, TenantAccountID: accountA, Reply: adminReply("79601701986", "hi2")},
		{TenantID: tenantID, TenantAccountID: accountA, Reply: adminReply("79601701987", "ok3")},
	})

	if len(groups) != 2 {
		t.Fatalf("expected 2 groups (one per account), got %d: %#v", len(groups), groups)
	}

	repliesA := groups[notifyGroupKey{TenantID: tenantID, TenantAccountID: accountA}]
	if len(repliesA) != 2 || repliesA[0].Message != "hi2" || repliesA[1].Message != "ok3" {
		t.Fatalf("account A group = %#v", repliesA)
	}
	repliesB := groups[notifyGroupKey{TenantID: tenantID, TenantAccountID: accountB}]
	if len(repliesB) != 1 || repliesB[0].Message != "hi1" {
		t.Fatalf("account B group = %#v", repliesB)
	}
	for key := range groups {
		if key.TenantID != tenantID {
			t.Fatalf("group key lost tenant_id: %#v", key)
		}
		if key.TenantAccountID == uuid.Nil {
			t.Fatalf("group key lost tenant_account_id: %#v", key)
		}
	}
}

// Requirements 3 and 4: every group results in a task that explicitly identifies
// its sender account.
func TestNotificationTaskCarriesSenderAccount(t *testing.T) {
	tenantID := uuid.New()
	accountA := uuid.New()
	accountB := uuid.New()

	groups := groupRepliesByTenantAccount([]observedReply{
		{TenantID: tenantID, TenantAccountID: accountA, Reply: adminReply("79601701986", "hi2")},
		{TenantID: tenantID, TenantAccountID: accountB, Reply: adminReply("79601701985", "hi1")},
	})

	for _, account := range []uuid.UUID{accountA, accountB} {
		key := notifyGroupKey{TenantID: tenantID, TenantAccountID: account}
		task := domain.TenantAdminNotificationTask{
			TenantID:        tenantID.String(),
			TenantAccountID: account.String(),
			TenantPhone:     "79601701985",
			Replies:         groups[key],
		}
		if task.TenantAccountID != account.String() {
			t.Fatalf("task tenant_account_id = %q, want %q", task.TenantAccountID, account)
		}
		if len(task.Replies) != 1 {
			t.Fatalf("task for %s must carry only its own reply, got %#v", account, task.Replies)
		}
	}
}

// The sender account of a reply comes from the worker result first, then from the
// account assigned to the dosed campaign target. It is never guessed.
func TestReplyAccountIDResolution(t *testing.T) {
	fromResult := uuid.New()
	fromTarget := uuid.New()

	if got := replyAccountID(fromResult, &domain.CampaignTarget{TenantAccountID: &fromTarget}); got != fromResult {
		t.Fatalf("worker result must win: got %s want %s", got, fromResult)
	}
	if got := replyAccountID(uuid.Nil, &domain.CampaignTarget{TenantAccountID: &fromTarget}); got != fromTarget {
		t.Fatalf("target account fallback: got %s want %s", got, fromTarget)
	}
	if got := replyAccountID(uuid.Nil, nil); got != uuid.Nil {
		t.Fatalf("no target: got %s want uuid.Nil", got)
	}
	if got := replyAccountID(uuid.Nil, &domain.CampaignTarget{}); got != uuid.Nil {
		t.Fatalf("target without account: got %s want uuid.Nil", got)
	}
}

// The sender account reported by a worker result: tenant_account_id is
// authoritative, account_id is the legacy field.
func TestResultAccountIDResolution(t *testing.T) {
	aid := uuid.New()
	if got := resultAccountID(domain.TargetResult{TenantAccountID: aid}); got != aid {
		t.Fatalf("tenant_account_id: got %s want %s", got, aid)
	}
	if got := resultAccountID(domain.TargetResult{AccountID: aid.String()}); got != aid {
		t.Fatalf("legacy account_id: got %s want %s", got, aid)
	}
	if got := resultAccountID(domain.TargetResult{AccountID: "not-a-uuid"}); got != uuid.Nil {
		t.Fatalf("invalid account_id: got %s want uuid.Nil", got)
	}
	if got := resultAccountID(domain.TargetResult{}); got != uuid.Nil {
		t.Fatalf("missing account: got %s want uuid.Nil", got)
	}
}

// Requirement 6: an admin notification is published to the queue of its own
// account, never to the former shared queue and never to another account's queue.
func TestTenantAdminNotifyQueueIsPerAccount(t *testing.T) {
	accountA := "d6464dd7-8e07-4228-948c-d726f3f13e9d"
	accountB := "76727a28-9119-485b-b1db-a5a76a8f89ba"

	queueA := TenantAdminNotifyQueue(accountA)
	if queueA != TenantAdminNotifyQueuePrefix+accountA {
		t.Fatalf("queue A = %s", queueA)
	}
	if !strings.HasPrefix(queueA, "tasks.messages.tenant_admin_notify.account.") {
		t.Fatalf("unexpected queue name %s", queueA)
	}
	if queueA == TenantAdminNotifyQueue(accountB) {
		t.Fatal("notify queues must differ per account")
	}
	if queueA == LegacyTenantAdminNotifyQueue {
		t.Fatal("admin notifications must not use the shared legacy queue")
	}
	if TenantAdminNotifyQueue(accountA) != TenantAdminNotifyQueue(accountA) {
		t.Fatal("queue derivation must be stable")
	}
}

// The reported regression: the deployment's tenant has the nil UUID
// (00000000-0000-0000-0000-000000000000). A successful admin notification result
// for that tenant must still be recognized as an ADMIN result (so its chat_id is
// persisted and later reused by every customer of the same account), and it must
// never be mistaken for a campaign/customer result.
func TestAdminNotificationResultDetectedWithNilUUIDTenant(t *testing.T) {
	accountA := uuid.MustParse("d6464dd7-8e07-4228-948c-d726f3f13e9d")

	admin := domain.TargetResult{
		// The nil UUID is the tenant's real id in this deployment, not a missing one.
		TenantID:        uuid.Nil,
		TenantAccountID: accountA,
		AccountID:       accountA.String(),
		PhoneNumber:     "9601701985",
		Status:          domain.TaskStatusSent,
		ChatID:          "CHAT_A",
		MessengerType:   "MAX",
	}
	if !isAdminNotificationResult(admin) {
		t.Fatal("admin result for the nil-UUID tenant must be detected")
	}
	// The sender account reported by the worker is authoritative.
	if got := resultAccountID(admin); got != accountA {
		t.Fatalf("authoritative sender account = %s, want %s", got, accountA)
	}

	// A normal (non-nil) tenant behaves identically.
	admin.TenantID = uuid.New()
	if !isAdminNotificationResult(admin) {
		t.Fatal("admin result for a normal tenant must be detected")
	}

	// A campaign/customer result must never be treated as an admin result.
	campaignResult := admin
	campaignResult.TargetID = uuid.New()
	campaignResult.CampaignID = uuid.New()
	campaignResult.ChatID = "customer-chat"
	if isAdminNotificationResult(campaignResult) {
		t.Fatal("campaign result must not be treated as an admin result")
	}

	// A failed admin send is not a successful admin notification result.
	failedAdmin := admin
	failedAdmin.Status = domain.TaskStatusFailed
	if isAdminNotificationResult(failedAdmin) {
		t.Fatal("failed result must not be treated as a successful admin result")
	}
}
