package repository

// SQL-level integration tests for the cold/warm slot reservation used by the
// CampaignDoser anti-ban spacing. They reuse the harness from anti_ban_test.go
// and skip automatically when no test database is reachable (DATABASE_URL or a
// PostgreSQL listening on localhost:5433).

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MagicGeny/aba-go-orchestrator/internal/domain"
	"github.com/google/uuid"
)

func getOrCreateQuota(t *testing.T, ctx context.Context, repo *PostgresRepository, tenantID uuid.UUID) *domain.TenantDailyQuota {
	t.Helper()
	q, err := repo.GetOrCreateTenantDailyQuota(ctx, tenantID, time.Now().UTC(), 5, 5)
	if err != nil {
		t.Fatalf("GetOrCreateTenantDailyQuota: %v", err)
	}
	return q
}

// setQuotaTimestamp points the given tenant_daily_quotas TIMESTAMPTZ column
// (last_cold_publish_at / last_warm_publish_at) at ts, or clears it with nil.
func setQuotaTimestamp(t *testing.T, ctx context.Context, repo *PostgresRepository, tenantID uuid.UUID, column string, ts *time.Time) {
	t.Helper()
	var err error
	if ts == nil {
		_, err = repo.pool.Exec(ctx, `UPDATE tenant_daily_quotas SET `+column+` = NULL WHERE tenant_id = $1`, tenantID)
	} else {
		_, err = repo.pool.Exec(ctx, `UPDATE tenant_daily_quotas SET `+column+` = $2 WHERE tenant_id = $1`, tenantID, ts)
	}
	if err != nil {
		t.Fatalf("set %s: %v", column, err)
	}
}

func setQuotaCounter(t *testing.T, ctx context.Context, repo *PostgresRepository, tenantID uuid.UUID, column string, value int) {
	t.Helper()
	if _, err := repo.pool.Exec(ctx, `UPDATE tenant_daily_quotas SET `+column+` = $2 WHERE tenant_id = $1`, tenantID, value); err != nil {
		t.Fatalf("set %s: %v", column, err)
	}
}

func todayUTC() time.Time {
	return time.Now().UTC().Truncate(24 * time.Hour)
}

// tsEqual compares a stored TIMESTAMPTZ (microsecond precision) against the
// in-memory want without failing on the nanosecond tail.
func tsEqual(got *time.Time, want time.Time) bool {
	return got != nil && got.Truncate(time.Microsecond).Equal(want.Truncate(time.Microsecond))
}

// ── Cold: existing behaviour preserved, but in whole seconds ──

func TestTryReserveColdSlot_SecondIntervalBlocking(t *testing.T) {
	repo, cleanup := setupTestDB(t)
	defer cleanup()
	ctx := context.Background()

	tenantID, _ := seedTenantAndAccount(t, ctx, repo.pool, 100)
	_ = getOrCreateQuota(t, ctx, repo, tenantID)

	quotaDate := todayUTC()
	now := time.Now().UTC()

	// First send: no previous publish -> allowed immediately without waiting.
	reserved, err := repo.TryReserveColdSlot(ctx, tenantID, quotaDate, now, 3*time.Second)
	if err != nil {
		t.Fatalf("first cold reserve: %v", err)
	}
	if !reserved {
		t.Fatal("first cold reserve must succeed (no previous publish)")
	}

	// Before the 3s interval elapses -> rejected.
	if reserved, err = repo.TryReserveColdSlot(ctx, tenantID, quotaDate, now.Add(2900*time.Millisecond), 3*time.Second); err != nil {
		t.Fatalf("early cold reserve: %v", err)
	} else if reserved {
		t.Fatal("cold reserve must be rejected before the interval elapses")
	}

	// Exactly after the interval elapses -> allowed again.
	if reserved, err = repo.TryReserveColdSlot(ctx, tenantID, quotaDate, now.Add(3010*time.Millisecond), 3*time.Second); err != nil {
		t.Fatalf("cold reserve after interval: %v", err)
	} else if !reserved {
		t.Fatal("cold reserve must succeed once the interval elapsed")
	}

	// The counter tracks successful reservations (existing behaviour).
	q, err := repo.GetOrCreateTenantDailyQuota(ctx, tenantID, quotaDate, 5, 5)
	if err != nil {
		t.Fatalf("reload quota: %v", err)
	}
	if q.ColdUsed != 2 {
		t.Fatalf("expected cold_used=2, got %d", q.ColdUsed)
	}
	if q.LastColdPublishAt == nil {
		t.Fatal("last_cold_publish_at must be set")
	}
}

// ── Warm: the FIRST send must go out immediately, without a full interval ──

func TestTryReserveWarmSlot_FirstSendImmediate(t *testing.T) {
	repo, cleanup := setupTestDB(t)
	defer cleanup()
	ctx := context.Background()

	tenantID, _ := seedTenantAndAccount(t, ctx, repo.pool, 100)
	_ = getOrCreateQuota(t, ctx, repo, tenantID)

	quotaDate := todayUTC()
	now := time.Now().UTC()

	setQuotaTimestamp(t, ctx, repo, tenantID, "last_warm_publish_at", nil)

	reserved, err := repo.TryReserveWarmSlot(ctx, tenantID, quotaDate, now, time.Hour, 100)
	if err != nil {
		t.Fatalf("first warm reserve: %v", err)
	}
	if !reserved {
		t.Fatal("first warm send must be allowed immediately even with a large interval")
	}

	q, err := repo.GetOrCreateTenantDailyQuota(ctx, tenantID, quotaDate, 5, 5)
	if err != nil {
		t.Fatalf("reload quota: %v", err)
	}
	if !tsEqual(q.LastWarmPublishAt, now) {
		t.Fatalf("last_warm_publish_at must equal the reservation time %s, got %v", now, q.LastWarmPublishAt)
	}
	// The reservation itself must not consume the daily counter: warm_used is
	// incremented only after the task really reaches the outbox.
	if q.WarmUsed != 0 {
		t.Fatalf("warm reservation must not touch warm_used, got %d", q.WarmUsed)
	}
}

func TestTryReserveWarmSlot_SecondBeforeIntervalFails(t *testing.T) {
	repo, cleanup := setupTestDB(t)
	defer cleanup()
	ctx := context.Background()

	tenantID, _ := seedTenantAndAccount(t, ctx, repo.pool, 100)
	quotaDate := todayUTC()
	now := time.Now().UTC()

	_ = getOrCreateQuota(t, ctx, repo, tenantID)

	reserved, err := repo.TryReserveWarmSlot(ctx, tenantID, quotaDate, now, 5*time.Second, 100)
	if err != nil {
		t.Fatalf("first warm reserve: %v", err)
	}
	if !reserved {
		t.Fatal("initial warm reserve must succeed")
	}

	if reserved, err = repo.TryReserveWarmSlot(ctx, tenantID, quotaDate, now.Add(2*time.Second), 5*time.Second, 100); err != nil {
		t.Fatalf("early warm reserve: %v", err)
	} else if reserved {
		t.Fatal("warm reserve must be rejected before the interval elapses")
	}
	// After the interval elapses the slot is available again.
	if reserved, err = repo.TryReserveWarmSlot(ctx, tenantID, quotaDate, now.Add(5100*time.Millisecond), 5*time.Second, 100); err != nil {
		t.Fatalf("warm reserve after interval: %v", err)
	} else if !reserved {
		t.Fatal("warm reserve must succeed after the interval elapsed")
	}
}

// ── Cold and warm intervals must be fully independent ──

func TestTryReserveWarmSlot_IndependentFromCold(t *testing.T) {
	repo, cleanup := setupTestDB(t)
	defer cleanup()
	ctx := context.Background()

	tenantID, _ := seedTenantAndAccount(t, ctx, repo.pool, 100)
	quotaDate := todayUTC()
	now := time.Now().UTC()

	_ = getOrCreateQuota(t, ctx, repo, tenantID)

	// A cold send has just happened: it must not block the first warm send.
	setQuotaTimestamp(t, ctx, repo, tenantID, "last_cold_publish_at", &now)
	setQuotaTimestamp(t, ctx, repo, tenantID, "last_warm_publish_at", nil)

	if reserved, err := repo.TryReserveWarmSlot(ctx, tenantID, quotaDate, now, time.Hour, 100); err != nil {
		t.Fatalf("warm reserve with fresh cold publish: %v", err)
	} else if !reserved {
		t.Fatal("warm slot must not wait for the cold interval")
	}

	// Conversely: with no cold send today, a fresh warm reservation must not
	// block a cold reservation — cold spacing is driven only by
	// last_cold_publish_at.
	setQuotaTimestamp(t, ctx, repo, tenantID, "last_cold_publish_at", nil)
	coldAt := now.Add(1 * time.Second)
	if reserved, err := repo.TryReserveColdSlot(ctx, tenantID, quotaDate, coldAt, time.Hour); err != nil {
		t.Fatalf("cold reserve with fresh warm reservation: %v", err)
	} else if !reserved {
		t.Fatal("cold slot must not wait for the warm interval")
	}

	q, err := repo.GetOrCreateTenantDailyQuota(ctx, tenantID, quotaDate, 5, 5)
	if err != nil {
		t.Fatalf("reload quota: %v", err)
	}
	if !tsEqual(q.LastColdPublishAt, coldAt) || !tsEqual(q.LastWarmPublishAt, now) {
		t.Fatalf("cold and warm timestamps must stay independent: cold=%v warm=%v",
			q.LastColdPublishAt, q.LastWarmPublishAt)
	}
}

// ── The warm daily limit gates the reservation ──

func TestTryReserveWarmSlot_DailyLimitBlocks(t *testing.T) {
	repo, cleanup := setupTestDB(t)
	defer cleanup()
	ctx := context.Background()

	tenantID, _ := seedTenantAndAccount(t, ctx, repo.pool, 100)
	quotaDate := todayUTC()
	now := time.Now().UTC()

	_ = getOrCreateQuota(t, ctx, repo, tenantID)

	// Limit reached: no reservation possible, even for the first send.
	setQuotaCounter(t, ctx, repo, tenantID, "warm_used", 500)
	if reserved, err := repo.TryReserveWarmSlot(ctx, tenantID, quotaDate, now, time.Second, 500); err != nil {
		t.Fatalf("warm reserve at limit: %v", err)
	} else if reserved {
		t.Fatal("warm reserve must be rejected when warm_used reached the daily limit")
	}

	// One below the limit: the reservation succeeds (the counter is still not
	// incremented here — IncrementWarmUsed owns that).
	setQuotaCounter(t, ctx, repo, tenantID, "warm_used", 499)
	if reserved, err := repo.TryReserveWarmSlot(ctx, tenantID, quotaDate, now, time.Second, 500); err != nil {
		t.Fatalf("warm reserve below limit: %v", err)
	} else if !reserved {
		t.Fatal("warm reserve must succeed below the daily limit")
	}

	q, err := repo.GetOrCreateTenantDailyQuota(ctx, tenantID, quotaDate, 5, 5)
	if err != nil {
		t.Fatalf("reload quota: %v", err)
	}
	if q.WarmUsed != 499 {
		t.Fatalf("warm_used must be unchanged by the reservation, got %d", q.WarmUsed)
	}
}

// ── Concurrent orchestrator instances: exactly one slot reservation wins ──

func TestTryReserveSlots_ConcurrentReservationsOneWinner(t *testing.T) {
	repo, cleanup := setupTestDB(t)
	defer cleanup()
	ctx := context.Background()

	warmTenant, _ := seedTenantAndAccount(t, ctx, repo.pool, 100)
	coldTenant, _ := seedTenantAndAccount(t, ctx, repo.pool, 100)
	quotaDate := todayUTC()
	now := time.Now().UTC()

	_ = getOrCreateQuota(t, ctx, repo, warmTenant)
	_ = getOrCreateQuota(t, ctx, repo, coldTenant)
	// Make both daily counters irrelevant for the race itself.
	setQuotaCounter(t, ctx, repo, warmTenant, "warm_used", 0)
	setQuotaCounter(t, ctx, repo, coldTenant, "cold_limit", 1000)

	const workers = 4
	var warmWins, coldWins int32
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if ok, err := repo.TryReserveWarmSlot(ctx, warmTenant, quotaDate, now, 60*time.Second, 1000); err != nil {
				t.Errorf("warm reserve: %v", err)
			} else if ok {
				atomic.AddInt32(&warmWins, 1)
			}
			if ok, err := repo.TryReserveColdSlot(ctx, coldTenant, quotaDate, now, 60*time.Second); err != nil {
				t.Errorf("cold reserve: %v", err)
			} else if ok {
				atomic.AddInt32(&coldWins, 1)
			}
		}()
	}
	wg.Wait()

	if warmWins != 1 {
		t.Fatalf("exactly one warm slot must be reservable before the interval, got %d", warmWins)
	}
	if coldWins != 1 {
		t.Fatalf("exactly one cold slot must be reservable before the interval, got %d", coldWins)
	}
}
