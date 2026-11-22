package spintax

import (
	"strings"
	"testing"
)

func TestNoSpintaxUnchanged(t *testing.T) {
	in := "Hello {user_name}"
	if got := Expand(in); got != in {
		t.Fatalf("expected unchanged %q, got %q", in, got)
	}
}

func TestSimpleGroupExpandsToOneVariant(t *testing.T) {
	variants := map[string]bool{"Hello": true, "Hi": true, "Hey": true}
	got := Expand("{Hello|Hi|Hey}")
	if !variants[got] {
		t.Fatalf("expected one of Hello/Hi/Hey, got %q", got)
	}
}

func TestMultipleGroupsExpandedIndependently(t *testing.T) {
	got := Expand("{A|B} {1|2}")
	if strings.Contains(got, "{") || strings.Contains(got, "}") || strings.Contains(got, "|") {
		t.Fatalf("expected all groups expanded, got %q", got)
	}
	parts := strings.Split(got, " ")
	if len(parts) != 2 || (parts[0] != "A" && parts[0] != "B") || (parts[1] != "1" && parts[1] != "2") {
		t.Fatalf("unexpected expansion %q", got)
	}
}

func TestUserNamePlaceholderPreserved(t *testing.T) {
	got := Expand("{Hi|Hey}, {user_name}!")
	if !strings.Contains(got, "{user_name}") {
		t.Fatalf("expected {user_name} preserved, got %q", got)
	}
	if strings.Contains(got, "{Hi|Hey}") {
		t.Fatalf("expected spintax group expanded, got %q", got)
	}
}

func TestMalformedInputDoesNotPanic(t *testing.T) {
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("Expand panicked on malformed input: %v", r)
		}
	}()
	for _, in := range []string{
		"{unclosed",
		"unclosed}",
		"{Hello|}",
		"{|}",
		"{}",
		"{user_name",
		"{a|{b|c}",
	} {
		_ = Expand(in)
	}
	// Unbalanced opener must be left as-is, not crash.
	if got := Expand("{unclosed"); got != "{unclosed" {
		t.Fatalf("expected malformed input unchanged, got %q", got)
	}
}
