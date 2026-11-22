package worker

import (
	"testing"
	"time"

	"github.com/MagicGeny/aba-go-orchestrator/internal/config"
	"github.com/MagicGeny/aba-go-orchestrator/internal/domain"
	"github.com/google/uuid"
)

func domainConfigForTest() config.Config {
	return config.Config{
		Location:             time.UTC,
		MaxRetryAttempts:     3,
		RetryDelayMinutes:    15,
		RabbitMQSendExchange: "tasks.messages.direct",
	}
}

// fixedTestTime keeps the admin-notification tests deterministic.
func fixedTestTime() time.Time {
	return time.Date(2026, 9, 22, 10, 0, 0, 0, time.UTC)
}

func TestPickAccountRoundRobin(t *testing.T) {
	tenantID := uuid.New()
	a1 := &domain.TenantAccount{ID: uuid.New(), AccountKey: "A", Status: domain.AccountStatusActive, DailyLimit: 10}
	a2 := &domain.TenantAccount{ID: uuid.New(), AccountKey: "B", Status: domain.AccountStatusActive, DailyLimit: 10}
	a3 := &domain.TenantAccount{ID: uuid.New(), AccountKey: "C", Status: domain.AccountStatusActive, DailyLimit: 10}
	accounts := []*domain.TenantAccount{a1, a2, a3}

	d := NewCampaignDoser(nil, domainConfigForTest())
	got := make([]string, 0, 9)
	for i := 0; i < 9; i++ {
		acc := d.pickAccount(tenantID, accounts, nil)
		if acc == nil {
			t.Fatalf("nil account at step %d", i)
		}
		got = append(got, acc.AccountKey)
	}
	want := []string{"A", "B", "C", "A", "B", "C", "A", "B", "C"}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("rr sequence=%v want %v", got, want)
		}
	}
}

func TestPickAccountPrefersWarmMapping(t *testing.T) {
	tenantID := uuid.New()
	a1 := &domain.TenantAccount{ID: uuid.New(), AccountKey: "A", Status: domain.AccountStatusActive, DailyLimit: 10}
	a2 := &domain.TenantAccount{ID: uuid.New(), AccountKey: "B", Status: domain.AccountStatusActive, DailyLimit: 10}
	accounts := []*domain.TenantAccount{a1, a2}
	d := NewCampaignDoser(nil, domainConfigForTest())
	preferred := a2.ID
	acc := d.pickAccount(tenantID, accounts, &preferred)
	if acc == nil || acc.ID != a2.ID {
		t.Fatalf("expected preferred B, got %#v", acc)
	}
}

func TestAccountRoutingUsesTenantAccountID(t *testing.T) {
	id := "8c1a2b3c-4d5e-6f70-8192-a3b4c5d6e7f8"
	if AccountRoutingKey(id) != "account."+id {
		t.Fatal(AccountRoutingKey(id))
	}
	if AccountSendQueue(id) != "tasks.messages.send.account."+id {
		t.Fatal(AccountSendQueue(id))
	}
}

func TestResolveTenantAccountID(t *testing.T) {
	aid := uuid.MustParse("8c1a2b3c-4d5e-6f70-8192-a3b4c5d6e7f8")
	msg := &domain.OutboxMessage{TenantAccountID: aid}
	if got := resolveTenantAccountID(msg, "", ""); got != aid.String() {
		t.Fatalf("got %s", got)
	}
	msg2 := &domain.OutboxMessage{}
	if got := resolveTenantAccountID(msg2, aid.String(), "legacy-key"); got != aid.String() {
		t.Fatalf("payload tenant_account_id: got %s", got)
	}
}
