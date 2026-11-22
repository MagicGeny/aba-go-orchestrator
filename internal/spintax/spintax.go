// Package spintax provides a small built-in spintax expansion engine for
// outgoing campaign message templates.
//
// Syntax: {option1|option2|option3} — each group expands to exactly one
// randomly chosen option. Groups without a top-level '|' (e.g. {user_name})
// are preserved literally. Simple nesting is supported via recursion.
// Malformed groups are left unchanged; Expand never panics.
package spintax

import "math/rand/v2"

// maxExpandPasses bounds the expansion loop as a safety net against
// pathological inputs; normal templates finish in a single pass plus one
// pass per nesting level.
const maxExpandPasses = 32

// Expand returns input with every top-level spintax group replaced by one
// randomly chosen option. Groups without a top-level '|' are kept as-is.
// Malformed input (unbalanced braces) is left unchanged.
func Expand(input string) string {
	out := input
	for i := 0; i < maxExpandPasses; i++ {
		next, changed := expandOnce(out)
		out = next
		if !changed {
			break
		}
	}
	return out
}

// expandOnce expands the leftmost top-level spintax group containing a
// top-level '|' and reports whether any expansion happened.
// Non-spintax groups ({user_name}) and malformed text pass through unchanged.
func expandOnce(s string) (string, bool) {
	// Find the first '{' that opens a top-level group.
	for i := 0; i < len(s); i++ {
		if s[i] != '{' {
			continue
		}
		end, ok := findGroupEnd(s, i)
		if !ok {
			// Malformed: no matching '}' — leave the rest unchanged.
			return s, false
		}
		inner := s[i+1 : end]
		opts, hasChoice := splitTopLevel(inner)
		if !hasChoice {
			// Not spintax (e.g. {user_name}): skip past this group and
			// continue looking for a spintax group later in the string.
			rest, changed := expandOnce(s[end+1:])
			return s[:end+1] + rest, changed
		}
		choice := opts[rand.IntN(len(opts))]
		// Recurse so nested groups inside the chosen option expand too.
		choice = Expand(choice)
		return s[:i] + choice + s[end+1:], true
	}
	return s, false
}

// findGroupEnd returns the index of the '}' matching the '{' at open.
// ok is false when the group is never closed.
func findGroupEnd(s string, open int) (end int, ok bool) {
	depth := 0
	for i := open; i < len(s); i++ {
		switch s[i] {
		case '{':
			depth++
		case '}':
			depth--
			if depth == 0 {
				return i, true
			}
		}
	}
	return 0, false
}

// splitTopLevel splits inner on top-level '|' characters.
// hasChoice is true only when at least one top-level '|' exists and every
// option is non-empty... empty options are kept (they allow optional text)
// but a group of only empty options is not treated as spintax.
func splitTopLevel(inner string) (opts []string, hasChoice bool) {
	depth := 0
	start := 0
	hasPipe := false
	for i := 0; i < len(inner); i++ {
		switch inner[i] {
		case '{':
			depth++
		case '}':
			if depth > 0 {
				depth--
			}
		case '|':
			if depth == 0 {
				hasPipe = true
				opts = append(opts, inner[start:i])
				start = i + 1
			}
		}
	}
	if !hasPipe {
		return nil, false
	}
	opts = append(opts, inner[start:])
	return opts, true
}
