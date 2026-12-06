package messaging

import (
	"fmt"
	"strings"
)

// MaxWorkingOnRunes bounds a working-on blurb's rune length.
const MaxWorkingOnRunes = 512

// CleanWorkingOn applies the one working-on blurb rule: surrounding whitespace
// is trimmed, an empty result is a cleared blurb, and a non-empty blurb carries
// at most MaxWorkingOnRunes runes with no control, format, line- or
// paragraph-separator characters. It returns the cleaned text and whether the
// input is admissible. The broker's /working_on writer and the supervisor's
// update authority share it, so no path can store a blurb the others reject.
func CleanWorkingOn(text string) (string, bool) {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		return "", true
	}
	if len([]rune(trimmed)) > MaxWorkingOnRunes {
		return "", false
	}
	if disallowedIdentifierRunes(trimmed) {
		return "", false
	}
	return trimmed, true
}

// WorkingOnRuleMessage renders the one refusal text for a blurb the rule
// rejects, naming every part of the rule so a caller can tell which one the
// blurb broke.
func WorkingOnRuleMessage(text string) string {
	return fmt.Sprintf("working_on must be at most %d characters with no control or formatting characters: %q", MaxWorkingOnRunes, text)
}
