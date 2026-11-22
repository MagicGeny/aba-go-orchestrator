package config

import (
	"testing"
	"time"
)

func TestIsWithinWorkWindowMoscow(t *testing.T) {
	cfg := Config{
		WorkWindowStartHour:   7,
		WorkWindowStartMinute: 0,
		WorkWindowEndHour:     21,
		WorkWindowEndMinute:   0,
		Location:              time.FixedZone("Europe/Moscow", 3*60*60),
	}

	inside := time.Date(2026, 8, 28, 10, 0, 0, 0, time.UTC) // 13:00 Moscow
	if !cfg.IsWithinWorkWindow(inside) {
		t.Fatalf("expected 13:00 Moscow to be inside window")
	}

	before := time.Date(2026, 8, 28, 3, 0, 0, 0, time.UTC) // 06:00 Moscow
	if cfg.IsWithinWorkWindow(before) {
		t.Fatalf("expected 06:00 Moscow to be outside window")
	}

	atEnd := time.Date(2026, 8, 28, 18, 0, 0, 0, time.UTC) // 21:00 Moscow, exclusive end
	if cfg.IsWithinWorkWindow(atEnd) {
		t.Fatalf("expected 21:00 Moscow to be outside window")
	}
}

// clearIntervalEnv unsets every new and legacy interval variable so a test can
// pin a fully deterministic configuration.
func clearIntervalEnv(t *testing.T) {
	t.Helper()
	for _, key := range []string{
		"INTERVAL_COLD_MIN_SECONDS", "INTERVAL_COLD_MAX_SECONDS",
		"INTERVAL_WARM_MIN_SECONDS", "INTERVAL_WARM_MAX_SECONDS",
		"INTERVAL_COLD_MIN_MINUTES", "INTERVAL_COLD_MAX_MINUTES",
		"INTERVAL_WARM_MIN_MINUTES", "INTERVAL_WARM_MAX_MINUTES",
	} {
		t.Setenv(key, "")
	}
}

func TestLoadFromEnvIntervalDefaults(t *testing.T) {
	clearIntervalEnv(t)

	cfg := LoadFromEnv()

	if cfg.IntervalColdMinSeconds != 1 || cfg.IntervalColdMaxSeconds != 1 {
		t.Fatalf("cold default must be 1 second, got min=%d max=%d",
			cfg.IntervalColdMinSeconds, cfg.IntervalColdMaxSeconds)
	}
	if cfg.IntervalWarmMinSeconds != 1 || cfg.IntervalWarmMaxSeconds != 1 {
		t.Fatalf("warm default must be 1 second, got min=%d max=%d",
			cfg.IntervalWarmMinSeconds, cfg.IntervalWarmMaxSeconds)
	}
	if got := cfg.RandomColdInterval(); got != time.Second {
		t.Fatalf("RandomColdInterval with defaults = %s, want 1s", got)
	}
	if got := cfg.RandomWarmInterval(); got != time.Second {
		t.Fatalf("RandomWarmInterval with defaults = %s, want 1s", got)
	}
}

func TestLoadFromEnvReadsSecondsVariables(t *testing.T) {
	clearIntervalEnv(t)
	t.Setenv("INTERVAL_COLD_MIN_SECONDS", "3")
	t.Setenv("INTERVAL_COLD_MAX_SECONDS", "8")
	t.Setenv("INTERVAL_WARM_MIN_SECONDS", "2")
	t.Setenv("INTERVAL_WARM_MAX_SECONDS", "9")

	cfg := LoadFromEnv()

	if cfg.IntervalColdMinSeconds != 3 || cfg.IntervalColdMaxSeconds != 8 {
		t.Fatalf("cold seconds misread: min=%d max=%d",
			cfg.IntervalColdMinSeconds, cfg.IntervalColdMaxSeconds)
	}
	if cfg.IntervalWarmMinSeconds != 2 || cfg.IntervalWarmMaxSeconds != 9 {
		t.Fatalf("warm seconds misread: min=%d max=%d",
			cfg.IntervalWarmMinSeconds, cfg.IntervalWarmMaxSeconds)
	}
}

func TestRandomColdIntervalRespectsBounds(t *testing.T) {
	cfg := Config{IntervalColdMinSeconds: 3, IntervalColdMaxSeconds: 5}
	for i := 0; i < 100; i++ {
		d := cfg.RandomColdInterval()
		if d < 3*time.Second || d > 5*time.Second {
			t.Fatalf("interval %s outside 3-5 seconds", d)
		}
		if d%time.Second != 0 {
			t.Fatalf("interval %s is not a whole number of seconds", d)
		}
	}
}

func TestRandomWarmIntervalRespectsBounds(t *testing.T) {
	cfg := Config{IntervalWarmMinSeconds: 2, IntervalWarmMaxSeconds: 9}
	for i := 0; i < 100; i++ {
		d := cfg.RandomWarmInterval()
		if d < 2*time.Second || d > 9*time.Second {
			t.Fatalf("interval %s outside 2-9 seconds", d)
		}
		if d%time.Second != 0 {
			t.Fatalf("interval %s is not a whole number of seconds", d)
		}
	}
}

func TestRandomIntervalHitsInclusiveBounds(t *testing.T) {
	sawMin, sawMax := false, false
	for i := 0; i < 500 && !(sawMin && sawMax); i++ {
		// pick so that reaching both bounds in a few hundred draws is certain
		d := randomIntervalSeconds(2, 3)
		if d == 2*time.Second {
			sawMin = true
		}
		if d == 3*time.Second {
			sawMax = true
		}
	}
	if !sawMin || !sawMax {
		t.Fatalf("inclusive bounds not reached: min=%v max=%v", sawMin, sawMax)
	}
}

func TestRandomIntervalMaxBelowMinFallsBackToMin(t *testing.T) {
	cfg := Config{IntervalColdMinSeconds: 5, IntervalColdMaxSeconds: 2}
	for i := 0; i < 50; i++ {
		if d := cfg.RandomColdInterval(); d != 5*time.Second {
			t.Fatalf("max<min must yield min (5s), got %s", d)
		}
	}
	cfg = Config{IntervalWarmMinSeconds: 7, IntervalWarmMaxSeconds: 3}
	for i := 0; i < 50; i++ {
		if d := cfg.RandomWarmInterval(); d != 7*time.Second {
			t.Fatalf("max<min must yield min (7s), got %s", d)
		}
	}
}

func TestRandomIntervalNeverBelowOneSecond(t *testing.T) {
	// Zero/negative values (e.g. a zero-value Config) must never produce a
	// zero or negative spacing.
	for _, cfg := range []Config{
		{},
		{IntervalColdMinSeconds: -1, IntervalColdMaxSeconds: -9, IntervalWarmMinSeconds: 0, IntervalWarmMaxSeconds: -3},
	} {
		for i := 0; i < 20; i++ {
			if d := cfg.RandomColdInterval(); d < time.Second {
				t.Fatalf("cold interval %s below 1s", d)
			}
			if d := cfg.RandomWarmInterval(); d < time.Second {
				t.Fatalf("warm interval %s below 1s", d)
			}
		}
	}
}

func TestSecondsVariablesTakePriorityOverLegacyMinutes(t *testing.T) {
	clearIntervalEnv(t)
	t.Setenv("INTERVAL_COLD_MIN_MINUTES", "10") // 600s if it won
	t.Setenv("INTERVAL_COLD_MIN_SECONDS", "7")  // must win
	t.Setenv("INTERVAL_WARM_MAX_MINUTES", "5")  // 300s: no seconds var set -> used
	t.Setenv("INTERVAL_WARM_MAX_SECONDS", "4")  // must win over minutes

	cfg := LoadFromEnv()

	if cfg.IntervalColdMinSeconds != 7 {
		t.Fatalf("INTERVAL_COLD_MIN_SECONDS must take priority, got %d", cfg.IntervalColdMinSeconds)
	}
	if cfg.IntervalWarmMaxSeconds != 4 {
		t.Fatalf("INTERVAL_WARM_MAX_SECONDS must take priority, got %d", cfg.IntervalWarmMaxSeconds)
	}
}

func TestLegacyMinutesFallbackConvertedToSeconds(t *testing.T) {
	clearIntervalEnv(t)
	t.Setenv("INTERVAL_WARM_MIN_MINUTES", "2")
	t.Setenv("INTERVAL_WARM_MAX_MINUTES", "5")
	t.Setenv("INTERVAL_COLD_MIN_MINUTES", "1")

	cfg := LoadFromEnv()

	if cfg.IntervalWarmMinSeconds != 120 {
		t.Fatalf("2 minutes must convert to 120s, got %d", cfg.IntervalWarmMinSeconds)
	}
	if cfg.IntervalWarmMaxSeconds != 300 {
		t.Fatalf("5 minutes must convert to 300s, got %d", cfg.IntervalWarmMaxSeconds)
	}
	if cfg.IntervalColdMinSeconds != 60 {
		t.Fatalf("1 minute must convert to 60s, got %d", cfg.IntervalColdMinSeconds)
	}
	// No legacy value for cold max -> default.
	if cfg.IntervalColdMaxSeconds != 1 {
		t.Fatalf("unset cold max must default to 1s, got %d", cfg.IntervalColdMaxSeconds)
	}
	for i := 0; i < 50; i++ {
		d := cfg.RandomWarmInterval()
		if d < 120*time.Second || d > 300*time.Second {
			t.Fatalf("warm interval %s outside 120-300 seconds", d)
		}
	}
}

func TestInvalidIntervalValuesFallBackToOneSecond(t *testing.T) {
	clearIntervalEnv(t)
	t.Setenv("INTERVAL_COLD_MIN_SECONDS", "abc")
	t.Setenv("INTERVAL_COLD_MAX_SECONDS", "-5")
	t.Setenv("INTERVAL_WARM_MIN_SECONDS", "0")
	t.Setenv("INTERVAL_WARM_MAX_MINUTES", "not-a-number")

	cfg := LoadFromEnv()

	for name, got := range map[string]int{
		"IntervalColdMinSeconds": cfg.IntervalColdMinSeconds,
		"IntervalColdMaxSeconds": cfg.IntervalColdMaxSeconds,
		"IntervalWarmMinSeconds": cfg.IntervalWarmMinSeconds,
		"IntervalWarmMaxSeconds": cfg.IntervalWarmMaxSeconds,
	} {
		if got != 1 {
			t.Fatalf("%s: invalid value must fall back to 1s, got %d", name, got)
		}
	}
}
