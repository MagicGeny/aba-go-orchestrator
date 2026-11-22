package worker

import (
	"context"
	"testing"
	"time"

	"github.com/MagicGeny/aba-go-orchestrator/internal/config"
	"github.com/MagicGeny/aba-go-orchestrator/internal/domain"
	"github.com/google/uuid"
)

// fakeDoserRepo implements only the repository methods CampaignDoser touches;
// every other interface method panics via the embedded nil interface so an
// unexpected call fails the test loudly.
type fakeDoserRepo struct {
	domain.CampaignRepository

	returningAccounts []*domain.TenantAccount
	returningQuota    *domain.TenantDailyQuota
	returningWarm     *domain.PendingTargetForDosing
	returningCold     *domain.PendingTargetForDosing

	reserveColdOK bool
	reserveWarmOK bool
	dosingResult  bool
	enqueueErr    error

	getNextWarmCalls   int
	getNextColdCalls   int
	reserveColdCalls   int
	reserveWarmCalls   int
	enqueueCalls       int
	incrementWarmCalls int
	reserveErr         error

	lastEnqueuePublishAt time.Time
	lastEnqueueTargetID  uuid.UUID
	lastEnqueueAccountID uuid.UUID

	lastReserveColdInterval time.Duration
	lastReserveWarmInterval time.Duration
	lastReserveWarmLimit    int

	assignAccounts []uuid.UUID
}

func (f *fakeDoserRepo) ListAssignableTenantAccounts(ctx context.Context, tenantID uuid.UUID, quotaDate time.Time, now time.Time) ([]*domain.TenantAccount, error) {
	return f.returningAccounts, nil
}

func (f *fakeDoserRepo) GetOrCreateTenantDailyQuota(ctx context.Context, tenantID uuid.UUID, quotaDate time.Time, coldMin, coldMax int) (*domain.TenantDailyQuota, error) {
	return f.returningQuota, nil
}

func (f *fakeDoserRepo) GetNextPendingWarmTarget(ctx context.Context, tenantID uuid.UUID) (*domain.PendingTargetForDosing, error) {
	f.getNextWarmCalls++
	return f.returningWarm, nil
}

func (f *fakeDoserRepo) GetNextPendingColdTarget(ctx context.Context, tenantID uuid.UUID) (*domain.PendingTargetForDosing, error) {
	f.getNextColdCalls++
	return f.returningCold, nil
}

func (f *fakeDoserRepo) TryReserveColdSlot(ctx context.Context, tenantID uuid.UUID, quotaDate time.Time, at time.Time, minInterval time.Duration) (bool, error) {
	f.reserveColdCalls++
	f.lastReserveColdInterval = minInterval
	if f.reserveErr != nil {
		return false, f.reserveErr
	}
	return f.reserveColdOK, nil
}

func (f *fakeDoserRepo) TryReserveWarmSlot(ctx context.Context, tenantID uuid.UUID, quotaDate time.Time, at time.Time, minInterval time.Duration, warmDailyLimit int) (bool, error) {
	f.reserveWarmCalls++
	f.lastReserveWarmInterval = minInterval
	f.lastReserveWarmLimit = warmDailyLimit
	if f.reserveErr != nil {
		return false, f.reserveErr
	}
	if f.reserveWarmOK {
		ts := at
		f.returningQuota.LastWarmPublishAt = &ts
	}
	return f.reserveWarmOK, nil
}

func (f *fakeDoserRepo) AssignAccountAndEnqueueTarget(ctx context.Context, targetID, tenantID, accountID uuid.UUID, eventType string, payload []byte, publishAt time.Time) (bool, error) {
	f.enqueueCalls++
	f.lastEnqueuePublishAt = publishAt
	f.lastEnqueueTargetID = targetID
	f.lastEnqueueAccountID = accountID
	f.assignAccounts = append(f.assignAccounts, accountID)
	return f.dosingResult, f.enqueueErr
}

func (f *fakeDoserRepo) IncrementWarmUsed(ctx context.Context, tenantID uuid.UUID, quotaDate time.Time) error {
	f.incrementWarmCalls++
	return nil
}

func (f *fakeDoserRepo) DeferRetryTargetsWithoutAccounts(ctx context.Context, tenantID uuid.UUID, nextAttemptAt time.Time) error {
	return nil
}

func TestDoserTickIntervalUses500ms(t *testing.T) {
	d := NewCampaignDoser(nil, config.Config{
		IntervalColdMinSeconds: 1,
		IntervalWarmMinSeconds: 1,
	})
	if got := d.doserTickInterval(); got != 500*time.Millisecond {
		t.Fatalf("tick = %s, want 500ms", got)
	}
}

func TestDoserTickIntervalNeverAboveSmallestConfiguredInterval(t *testing.T) {
	d := NewCampaignDoser(nil, config.Config{
		IntervalColdMinSeconds: 60,
		IntervalWarmMinSeconds: 2,
	})
	if got := d.doserTickInterval(); got != 500*time.Millisecond {
		t.Fatalf("tick = %s, want 500ms", got)
	}
	// Degenerate hand-built config: still a positive, sub-second tick.
	d2 := NewCampaignDoser(nil, config.Config{})
	if got := d2.doserTickInterval(); got != 500*time.Millisecond {
		t.Fatalf("zero-config tick = %s, want 500ms fallback", got)
	}
}

// ── Doser behaviour helpers ──

func doserTestConfig() config.Config {
	return config.Config{
		LimitColdMin:           100,
		LimitColdMax:           100,
		LimitWarmDaily:         500,
		WorkWindowStart:        "00:00",
		WorkWindowEnd:          "23:59",
		WorkWindowStartHour:    0,
		WorkWindowStartMinute:  0,
		WorkWindowEndHour:      23,
		WorkWindowEndMinute:    59,
		IntervalColdMinSeconds: 1,
		IntervalColdMaxSeconds: 1,
		IntervalWarmMinSeconds: 1,
		IntervalWarmMaxSeconds: 1,
		Location:               time.UTC,
		MaxRetryAttempts:       3,
	}
}

func doserTestAccounts(tenantID uuid.UUID) []*domain.TenantAccount {
	return []*domain.TenantAccount{
		{ID: uuid.MustParse("00000000-0000-0000-0000-000000000001"), TenantID: tenantID, AccountKey: "acc-1", Status: domain.AccountStatusActive, DailyLimit: 100},
		{ID: uuid.MustParse("00000000-0000-0000-0000-000000000002"), TenantID: tenantID, AccountKey: "acc-2", Status: domain.AccountStatusActive, DailyLimit: 100},
	}
}

func warmTargetFixture(tenantID uuid.UUID) *domain.PendingTargetForDosing {
	return &domain.PendingTargetForDosing{
		TargetID:        uuid.MustParse("10000000-0000-0000-0000-000000000001"),
		CampaignID:      uuid.MustParse("20000000-0000-0000-0000-000000000001"),
		TenantID:        tenantID,
		ClientName:      "Test Client",
		PhoneNormalized: "90000000001",
		MessageTemplate: "Hi {user_name}",
		ChatID:          "chat-1",
		IsWarm:          true,
		MessengerType:   "MAX",
	}
}

func coldTargetFixture(tenantID uuid.UUID) *domain.PendingTargetForDosing {
	return &domain.PendingTargetForDosing{
		TargetID:        uuid.MustParse("30000000-0000-0000-0000-000000000001"),
		CampaignID:      uuid.MustParse("20000000-0000-0000-0000-000000000001"),
		TenantID:        tenantID,
		ClientName:      "Cold Client",
		PhoneNormalized: "90000000002",
		MessageTemplate: "Hi {user_name}",
		IsWarm:          false,
		MessengerType:   "MAX",
	}
}

func newDoserWithFake() (*CampaignDoser, *fakeDoserRepo, uuid.UUID) {
	tenantID := uuid.MustParse("40000000-0000-0000-0000-000000000001")
	fake := &fakeDoserRepo{
		returningAccounts: doserTestAccounts(tenantID),
		returningQuota: &domain.TenantDailyQuota{
			TenantID:  tenantID,
			ColdLimit: 100,
			ColdUsed:  0,
			WarmUsed:  0,
		},
		reserveColdOK: true,
		reserveWarmOK: true,
		dosingResult:  true,
	}
	return NewCampaignDoser(fake, doserTestConfig()), fake, tenantID
}

// 1. The first warm target is sent immediately: publish_at equals the dosing
// moment, not "now + full interval".
func TestDoseTenant_WarmFirstSendImmediate(t *testing.T) {
	d, fake, tenantID := newDoserWithFake()
	fake.returningWarm = warmTargetFixture(tenantID)

	before := time.Now().UTC()
	if err := d.doseTenant(context.Background(), tenantID); err != nil {
		t.Fatalf("doseTenant: %v", err)
	}
	after := time.Now().UTC()

	if fake.getNextWarmCalls != 1 || fake.reserveWarmCalls != 1 {
		t.Fatalf("expected warm target fetched and slot reserved once, got fetch=%d reserve=%d",
			fake.getNextWarmCalls, fake.reserveWarmCalls)
	}
	if fake.enqueueCalls != 1 {
		t.Fatalf("expected 1 enqueue, got %d", fake.enqueueCalls)
	}
	if fake.lastEnqueuePublishAt.Before(before) || fake.lastEnqueuePublishAt.After(after) {
		t.Fatalf("first warm publish_at must be the dosing moment, got %s (window %s..%s)",
			fake.lastEnqueuePublishAt, before, after)
	}
	if fake.lastReserveWarmInterval != time.Second {
		t.Fatalf("warm reservation must use the configured 1s interval, got %s", fake.lastReserveWarmInterval)
	}
	if fake.lastReserveWarmLimit != 500 {
		t.Fatalf("warm reservation must enforce LimitWarmDaily=500, got %d", fake.lastReserveWarmLimit)
	}
	if fake.incrementWarmCalls != 1 {
		t.Fatalf("successfully enqueued warm task must increment warm_used, got %d calls", fake.incrementWarmCalls)
	}
}

// 2. Before the warm interval elapses no warm task may appear: the doser does
// not even fetch a warm target, and cold dosing continues in that tick.
func TestDoseTenant_WarmWaitsForInterval(t *testing.T) {
	d, fake, tenantID := newDoserWithFake()
	ago := time.Now().UTC().Add(-500 * time.Millisecond)
	fake.returningQuota.LastWarmPublishAt = &ago
	fake.returningCold = coldTargetFixture(tenantID)

	if err := d.doseTenant(context.Background(), tenantID); err != nil {
		t.Fatalf("doseTenant: %v", err)
	}

	if fake.getNextWarmCalls != 0 || fake.reserveWarmCalls != 0 || fake.enqueueCalls < 1 {
		t.Fatalf("warm must be blocked before interval: fetch=%d reserve=%d enqueue=%d",
			fake.getNextWarmCalls, fake.reserveWarmCalls, fake.enqueueCalls)
	}
	if fake.incrementWarmCalls != 0 {
		t.Fatalf("warm_used must not grow while waiting, got %d increments", fake.incrementWarmCalls)
	}
	if fake.lastEnqueueTargetID != fake.returningCold.TargetID {
		t.Fatalf("cold target must be dosed while warm waits, got %s", fake.lastEnqueueTargetID)
	}
}

// 3. After the interval elapses the warm slot is reservable again — and the
// freshly reserved timestamp blocks an immediate second reservation, so the
// same target is never re-dosed into a second outbox row.
func TestDoseTenant_WarmAllowedAgainAfterInterval(t *testing.T) {
	d, fake, tenantID := newDoserWithFake()
	ago := time.Now().UTC().Add(-2 * time.Second)
	fake.returningQuota.LastWarmPublishAt = &ago
	fake.returningWarm = warmTargetFixture(tenantID)

	if err := d.doseTenant(context.Background(), tenantID); err != nil {
		t.Fatalf("doseTenant: %v", err)
	}
	if fake.reserveWarmCalls != 1 || fake.enqueueCalls != 1 {
		t.Fatalf("expected 1 reservation and 1 enqueue, got reserve=%d enqueue=%d",
			fake.reserveWarmCalls, fake.enqueueCalls)
	}

	// The fake reservation stamps LastWarmPublishAt at `now` (like the SQL),
	// so an immediate second dosing pass must not touch the warm path again.
	if err := d.doseTenant(context.Background(), tenantID); err != nil {
		t.Fatalf("second doseTenant: %v", err)
	}
	if fake.getNextWarmCalls != 1 || fake.enqueueCalls != 1 {
		t.Fatalf("no second warm dose expected: fetch=%d enqueue=%d",
			fake.getNextWarmCalls, fake.enqueueCalls)
	}
	if fake.incrementWarmCalls != 1 {
		t.Fatalf("warm_used must still count a single enqueue, got %d", fake.incrementWarmCalls)
	}
}

// 4. A failed warm reservation must not enqueue anything.
func TestDoseTenant_WarmReservationRejected(t *testing.T) {
	d, fake, tenantID := newDoserWithFake()
	fake.returningWarm = warmTargetFixture(tenantID)
	fake.reserveWarmOK = false

	if err := d.doseTenant(context.Background(), tenantID); err != nil {
		t.Fatalf("doseTenant: %v", err)
	}
	if fake.reserveWarmCalls == 0 {
		t.Fatal("expected a warm reservation attempt")
	}
	if fake.enqueueCalls != 0 || fake.incrementWarmCalls != 0 {
		t.Fatalf("rejected reservation must not enqueue or count, got enqueue=%d warm_used++=%d",
			fake.enqueueCalls, fake.incrementWarmCalls)
	}
}

// 5. warm_used grows only for a task that really reached the outbox — not
// when the assignment reports "not eligible" or fails.
func TestDoseTenant_WarmCountedOnlyOnSuccessfulEnqueue(t *testing.T) {
	d, fake, tenantID := newDoserWithFake()
	fake.returningWarm = warmTargetFixture(tenantID)
	fake.dosingResult = false // target no longer eligible

	if err := d.doseTenant(context.Background(), tenantID); err != nil {
		t.Fatalf("doseTenant (not eligible): %v", err)
	}
	if fake.enqueueCalls != 1 {
		t.Fatalf("expected one enqueue attempt, got %d", fake.enqueueCalls)
	}
	if fake.incrementWarmCalls != 0 {
		t.Fatalf("warm_used must not grow for a non-eligible target, got %d", fake.incrementWarmCalls)
	}

	d2, fake2, tenantID2 := newDoserWithFake()
	fake2.returningWarm = warmTargetFixture(tenantID2)
	fake2.enqueueErr = context.DeadlineExceeded

	if err := d2.doseTenant(context.Background(), tenantID2); err != nil {
		t.Fatalf("doseTenant (enqueue error): %v", err)
	}
	if fake2.incrementWarmCalls != 0 {
		t.Fatalf("warm_used must not grow on failed enqueue, got %d", fake2.incrementWarmCalls)
	}
}

// 6. LimitWarmDaily is still enforced before any warm work happens.
func TestDoseTenant_WarmDailyLimitRespected(t *testing.T) {
	d, fake, tenantID := newDoserWithFake()
	fake.returningQuota.WarmUsed = doserTestConfig().LimitWarmDaily
	fake.returningWarm = warmTargetFixture(tenantID)

	if err := d.doseTenant(context.Background(), tenantID); err != nil {
		t.Fatalf("doseTenant: %v", err)
	}
	if fake.getNextWarmCalls != 0 || fake.reserveWarmCalls != 0 || fake.enqueueCalls != 0 {
		t.Fatalf("warm daily limit must block the warm path: fetch=%d reserve=%d enqueue=%d",
			fake.getNextWarmCalls, fake.reserveWarmCalls, fake.enqueueCalls)
	}
}

// 7. A fresh cold publish timestamp must not delay warm sends, and vice versa
// the warm reservation must not reserve anything through the cold gate.
func TestDoseTenant_WarmIndependentFromColdTimestamp(t *testing.T) {
	d, fake, tenantID := newDoserWithFake()
	fresh := time.Now().UTC()
	fake.returningQuota.LastColdPublishAt = &fresh // cold just sent
	fake.returningWarm = warmTargetFixture(tenantID)

	if err := d.doseTenant(context.Background(), tenantID); err != nil {
		t.Fatalf("doseTenant: %v", err)
	}
	if fake.reserveWarmCalls != 1 || fake.enqueueCalls != 1 {
		t.Fatalf("warm must proceed regardless of last_cold_publish_at, got reserve=%d enqueue=%d",
			fake.reserveWarmCalls, fake.enqueueCalls)
	}
	if fake.reserveColdCalls != 0 {
		t.Fatalf("warm dosing must not reserve cold slots, got %d", fake.reserveColdCalls)
	}
}

// 8. Cold dosing keeps its established flow: interval gate first, atomic
// reservation, immediate publish, no warm counters involved.
func TestDoseTenant_ColdFlowPreserved(t *testing.T) {
	d, fake, tenantID := newDoserWithFake()
	ago := time.Now().UTC().Add(-2 * time.Second)
	fake.returningQuota.LastColdPublishAt = &ago
	fake.returningCold = coldTargetFixture(tenantID)

	before := time.Now().UTC()
	if err := d.doseTenant(context.Background(), tenantID); err != nil {
		t.Fatalf("doseTenant: %v", err)
	}
	after := time.Now().UTC()

	if fake.reserveColdCalls != 1 {
		t.Fatalf("expected one cold reservation, got %d", fake.reserveColdCalls)
	}
	if fake.lastReserveColdInterval != time.Second {
		t.Fatalf("cold reservation must use the 1s interval, got %s", fake.lastReserveColdInterval)
	}
	if fake.enqueueCalls != 1 || fake.lastEnqueueTargetID != fake.returningCold.TargetID {
		t.Fatalf("cold target must be enqueued once, got enqueue=%d target=%s",
			fake.enqueueCalls, fake.lastEnqueueTargetID)
	}
	if fake.lastEnqueuePublishAt.Before(before) || fake.lastEnqueuePublishAt.After(after) {
		t.Fatalf("cold publish_at must be the dosing moment, got %s", fake.lastEnqueuePublishAt)
	}
	if fake.incrementWarmCalls != 0 {
		t.Fatalf("cold dosing must not touch warm_used, got %d", fake.incrementWarmCalls)
	}
}

// 9. Cold is still not even fetched while the cold interval has not elapsed.
func TestDoseTenant_ColdEarlyExitPreserved(t *testing.T) {
	d, fake, tenantID := newDoserWithFake()
	fake.returningQuota.LastColdPublishAt = ptrTime(time.Now().UTC())
	fake.returningCold = coldTargetFixture(tenantID)

	if err := d.doseTenant(context.Background(), tenantID); err != nil {
		t.Fatalf("doseTenant: %v", err)
	}
	if fake.getNextColdCalls != 0 || fake.reserveColdCalls != 0 || fake.enqueueCalls != 0 {
		t.Fatalf("cold must stay blocked inside its interval: fetch=%d reserve=%d enqueue=%d",
			fake.getNextColdCalls, fake.reserveColdCalls, fake.enqueueCalls)
	}
}

// 10. AccountRound-Robin distribution survives warm dosing.
func TestDoseTenant_WarmRoundRobinAcrossAccounts(t *testing.T) {
	d, fake, tenantID := newDoserWithFake()
	fake.returningWarm = warmTargetFixture(tenantID)

	for i := 0; i < 2; i++ {
		// Reset the warm spacing as if the previous interval elapsed.
		ago := time.Now().UTC().Add(-2 * time.Second)
		fake.returningQuota.LastWarmPublishAt = &ago
		if err := d.doseTenant(context.Background(), tenantID); err != nil {
			t.Fatalf("doseTenant #%d: %v", i, err)
		}
	}
	want := []uuid.UUID{
		uuid.MustParse("00000000-0000-0000-0000-000000000001"),
		uuid.MustParse("00000000-0000-0000-0000-000000000002"),
	}
	if len(fake.assignAccounts) != len(want) {
		t.Fatalf("expected %d assignments, got %v", len(want), fake.assignAccounts)
	}
	for i := range want {
		if fake.assignAccounts[i] != want[i] {
			t.Fatalf("assignment #%d = %s, want %s", i, fake.assignAccounts[i], want[i])
		}
	}
}

// 11. Diagnostics: the dosing trace carries the chosen interval (seconds) and
// the contact type; the phone is masked.
func TestDoseTraceCarriesIntervalAndMasksPhone(t *testing.T) {
	tenantID := uuid.MustParse("40000000-0000-0000-0000-000000000001")
	target := warmTargetFixture(tenantID)
	target.PhoneNormalized = "9159570933"
	account := doserTestAccounts(tenantID)[0]

	trace := doseTrace(target, account, "MAX", "warm", domain.OutboxEventSendExistingChat, true, time.Now().UTC(), 3*time.Second)

	if trace["contact_type"] != "warm" {
		t.Fatalf("contact_type = %v", trace["contact_type"])
	}
	if trace["tenant_id"] != tenantID.String() || trace["tenant_account_id"] != account.ID.String() {
		t.Fatalf("trace must carry tenant and account ids: %v", trace)
	}
	if trace["interval_seconds"] != float64(3) {
		t.Fatalf("interval_seconds = %v, want 3", trace["interval_seconds"])
	}
	if got, _ := trace["phone"].(string); got == "9159570933" {
		t.Fatal("trace must not carry the full phone number")
	}
}

func ptrTime(ts time.Time) *time.Time { return &ts }
