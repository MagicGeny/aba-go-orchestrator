package config

import (
	"log"
	"math/rand"
	"os"
	"strconv"
	"strings"
	"time"

	_ "time/tzdata"
)

// defaultIntervalSeconds is the fallback send-spacing value (1 second).
// Intervals are always whole seconds and never smaller than this, so the
// spacing between sends can never become zero or negative.
const defaultIntervalSeconds = 1

const secondsPerMinute = 60

type Config struct {
	LimitColdMin           int
	LimitColdMax           int
	LimitColdEstimatedAvg  int
	LimitWarmDaily         int
	WorkWindowStart        string
	WorkWindowEnd          string
	IntervalColdMinSeconds int
	IntervalColdMaxSeconds int
	IntervalWarmMinSeconds int
	IntervalWarmMaxSeconds int
	WorkWindowStartHour    int
	WorkWindowStartMinute  int
	WorkWindowEndHour      int
	WorkWindowEndMinute    int
	Location               *time.Location
	DisableAutoPolling     bool
	MaxRetryAttempts       int
	RetryDelayMinutes      int
	AccountCooldownMinutes int
	RabbitMQSendExchange   string
	// UnsubscribeVariants holds the raw configured exact-match reply texts
	// that mean "unsubscribe". UnsubscribeSet holds the normalized forms.
	UnsubscribeVariants []string
	UnsubscribeSet      map[string]struct{}
}

func LoadFromEnv() Config {
	//config args
	cfg := Config{
		LimitColdMin:           envInt("LIMIT_COLD_MIN", 141),
		LimitColdMax:           envInt("LIMIT_COLD_MAX", 159),
		LimitColdEstimatedAvg:  envInt("LIMIT_COLD_ESTIMATED_AVG", 150),
		LimitWarmDaily:         envInt("LIMIT_WARM_DAILY", 500),
		WorkWindowStart:        envString("WORK_WINDOW_START", "10:01"),
		WorkWindowEnd:          envString("WORK_WINDOW_END", "20:50"),
		IntervalColdMinSeconds: envIntervalSeconds("INTERVAL_COLD_MIN_SECONDS", "INTERVAL_COLD_MIN_MINUTES"),
		IntervalColdMaxSeconds: envIntervalSeconds("INTERVAL_COLD_MAX_SECONDS", "INTERVAL_COLD_MAX_MINUTES"),
		IntervalWarmMinSeconds: envIntervalSeconds("INTERVAL_WARM_MIN_SECONDS", "INTERVAL_WARM_MIN_MINUTES"),
		IntervalWarmMaxSeconds: envIntervalSeconds("INTERVAL_WARM_MAX_SECONDS", "INTERVAL_WARM_MAX_MINUTES"),
		Location:               loadLocation(),
		DisableAutoPolling:     envBool("DISABLE_AUTO_POLLING", true),
		MaxRetryAttempts:       envInt("MAX_RETRY_ATTEMPTS", 3),
		RetryDelayMinutes:      envInt("RETRY_DELAY_MINUTES", 15),
		AccountCooldownMinutes: envInt("ACCOUNT_COOLDOWN_MINUTES", 60),
		RabbitMQSendExchange:   envString("RABBITMQ_SEND_EXCHANGE", "tasks.messages.direct"),
		UnsubscribeVariants:    parseUnsubscribeVariants(os.Getenv("UNSUBSCRIBE_VARIANTS")),
	}
	cfg.UnsubscribeSet = buildUnsubscribeSet(cfg.UnsubscribeVariants)
	parseWorkWindow(&cfg)
	log.Printf("config: timezone=%s work_window=%s-%s cold_interval=%d-%d sec warm_interval=%d-%d sec",
		cfg.Location.String(), cfg.WorkWindowStart, cfg.WorkWindowEnd,
		cfg.IntervalColdMinSeconds, cfg.IntervalColdMaxSeconds,
		cfg.IntervalWarmMinSeconds, cfg.IntervalWarmMaxSeconds)
	return cfg
}

func (c Config) IsWithinWorkWindow(now time.Time) bool {
	local := now.In(c.Location)
	start := time.Date(local.Year(), local.Month(), local.Day(), c.WorkWindowStartHour, c.WorkWindowStartMinute, 0, 0, c.Location)
	end := time.Date(local.Year(), local.Month(), local.Day(), c.WorkWindowEndHour, c.WorkWindowEndMinute, 0, 0, c.Location)
	return !local.Before(start) && local.Before(end)
}

// RandomColdInterval returns a random whole-second duration between
// IntervalColdMinSeconds and IntervalColdMaxSeconds (inclusive). When max < min
// the minimum wins, and values below 1 second fall back to the 1-second default,
// so the result is never zero or negative.
func (c Config) RandomColdInterval() time.Duration {
	return randomIntervalSeconds(c.IntervalColdMinSeconds, c.IntervalColdMaxSeconds)
}

// RandomWarmInterval returns a random whole-second duration between
// IntervalWarmMinSeconds and IntervalWarmMaxSeconds (inclusive), independent of
// the cold interval. When max < min the minimum wins, and values below 1 second
// fall back to the 1-second default.
func (c Config) RandomWarmInterval() time.Duration {
	return randomIntervalSeconds(c.IntervalWarmMinSeconds, c.IntervalWarmMaxSeconds)
}

// randomIntervalSeconds picks a random whole-second value in [minSeconds, maxSeconds].
func randomIntervalSeconds(minSeconds, maxSeconds int) time.Duration {
	if minSeconds < defaultIntervalSeconds {
		minSeconds = defaultIntervalSeconds
	}
	if maxSeconds < minSeconds {
		maxSeconds = minSeconds
	}
	seconds := minSeconds
	if maxSeconds > minSeconds {
		seconds = minSeconds + rand.Intn(maxSeconds-minSeconds+1)
	}
	return time.Duration(seconds) * time.Second
}

func (c Config) RetryDelay() time.Duration {
	mins := c.RetryDelayMinutes
	if mins < 1 {
		mins = 15
	}
	return time.Duration(mins) * time.Minute
}

func (c Config) AccountCooldown() time.Duration {
	mins := c.AccountCooldownMinutes
	if mins < 1 {
		mins = 60
	}
	return time.Duration(mins) * time.Minute
}

// NextDayWorkStart returns the next work-window start after `now` in the configured timezone.
func (c Config) NextDayWorkStart(now time.Time) time.Time {
	local := now.In(c.Location)
	start := time.Date(local.Year(), local.Month(), local.Day(), c.WorkWindowStartHour, c.WorkWindowStartMinute, 0, 0, c.Location)
	if !local.Before(start) {
		start = start.AddDate(0, 0, 1)
	}
	return start.UTC()
}

// IsUnsubscribeReply reports whether text is an exact configured
// unsubscribe reply after normalization (trim, lowercase, collapse inner
// whitespace). Matching is exact: no substring or fuzzy matching.
func (c Config) IsUnsubscribeReply(text string) bool {
	if len(c.UnsubscribeSet) == 0 {
		return normalizeUnsubscribe(text) == normalizeUnsubscribe("@")
	}
	_, ok := c.UnsubscribeSet[normalizeUnsubscribe(text)]
	return ok
}

// parseUnsubscribeVariants splits a semicolon-separated UNSUBSCRIBE_VARIANTS
// value. Semicolons are used because phrases may contain commas.
// Missing or empty input defaults to ["@"] for backward compatibility.
func parseUnsubscribeVariants(raw string) []string {
	var out []string
	for _, part := range strings.Split(raw, ";") {
		if v := strings.TrimSpace(part); v != "" {
			out = append(out, v)
		}
	}
	if len(out) == 0 {
		return []string{"@"}
	}
	return out
}

func buildUnsubscribeSet(variants []string) map[string]struct{} {
	set := make(map[string]struct{}, len(variants))
	for _, v := range variants {
		if n := normalizeUnsubscribe(v); n != "" {
			set[n] = struct{}{}
		}
	}
	if len(set) == 0 {
		set[normalizeUnsubscribe("@")] = struct{}{}
	}
	return set
}

// normalizeUnsubscribe trims, lowercases, and collapses repeated inner
// whitespace so " НЕТ " and "не   надо" match their configured variants.
func normalizeUnsubscribe(s string) string {
	return strings.Join(strings.Fields(strings.ToLower(strings.TrimSpace(s))), " ")
}

func envString(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func envInt(key string, fallback int) int {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return n
}

// envIntervalSeconds loads a send-spacing interval in whole seconds.
// The new secondsKey variable (INTERVAL_*_SECONDS) has priority. When it is
// absent, the legacy minutesKey variable (INTERVAL_*_MINUTES), if set, is
// converted to seconds for backward compatibility with existing .env files.
// Missing or invalid values (not a number, < 1 second) fall back to the
// 1-second default so the configured spacing is never zero or negative.
func envIntervalSeconds(secondsKey, legacyMinutesKey string) int {
	if v := strings.TrimSpace(os.Getenv(secondsKey)); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= defaultIntervalSeconds {
			return n
		}
		log.Printf("config: invalid %s=%q (must be an integer >= 1 second); using default %ds",
			secondsKey, v, defaultIntervalSeconds)
		return defaultIntervalSeconds
	}
	if v := strings.TrimSpace(os.Getenv(legacyMinutesKey)); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= defaultIntervalSeconds {
			return n * secondsPerMinute
		}
		log.Printf("config: invalid %s=%q; using default %ds", legacyMinutesKey, v, defaultIntervalSeconds)
	}
	return defaultIntervalSeconds
}

func envBool(key string, fallback bool) bool {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return fallback
	}
	return b
}

func loadLocation() *time.Location {
	tz := strings.TrimSpace(os.Getenv("TZ"))
	if tz == "" {
		tz = "Europe/Moscow"
	}
	loc, err := time.LoadLocation(tz)
	if err != nil {
		log.Printf("config: failed to load timezone %q (%v); using fixed UTC+3 (Moscow)", tz, err)
		return time.FixedZone("Europe/Moscow", 3*60*60)
	}
	return loc
}

func parseWorkWindow(cfg *Config) {
	cfg.WorkWindowStartHour, cfg.WorkWindowStartMinute = parseHHMM(cfg.WorkWindowStart, 7, 0)
	cfg.WorkWindowEndHour, cfg.WorkWindowEndMinute = parseHHMM(cfg.WorkWindowEnd, 21, 0)
}

func parseHHMM(raw string, defaultHour, defaultMinute int) (int, int) {
	parts := strings.Split(raw, ":")
	if len(parts) != 2 {
		return defaultHour, defaultMinute
	}
	h, errH := strconv.Atoi(strings.TrimSpace(parts[0]))
	m, errM := strconv.Atoi(strings.TrimSpace(parts[1]))
	if errH != nil || errM != nil || h < 0 || h > 23 || m < 0 || m > 59 {
		return defaultHour, defaultMinute
	}
	return h, m
}
