package stable

import (
	"regexp"
	"strings"

	"github.com/charmbracelet/x/ansi"
)

const lifecyclePrefix = "[avenor lifecycle: "

// The label is Go %q-quoted and may contain escaped quotes.
var lifecycleHeader = regexp.MustCompile(`^ run "(?:[^"\\]|\\.)*" \(([^)]+)\)`)

type LifecycleNotice struct {
	Status  string
	ChildID string
	Body    string
}

// ParseLifecycleNotice recognizes only the supervisor header. Child output
// in the body cannot change which run the notice identifies.
func ParseLifecycleNotice(text string) (LifecycleNotice, bool) {
	header, body, _ := strings.Cut(text, "\n")
	header, ok := strings.CutPrefix(header, lifecyclePrefix)
	if !ok {
		return LifecycleNotice{}, false
	}
	status, rest, _ := strings.Cut(header, "]")
	match := lifecycleHeader.FindStringSubmatch(rest)
	if match == nil {
		return LifecycleNotice{}, false
	}
	return LifecycleNotice{Status: status, ChildID: match[1], Body: body}, true
}

// CodeFence returns a Markdown fence no backtick run in text can close.
func CodeFence(text string) string {
	width, run := 3, 0
	for _, r := range text {
		if r == '`' {
			run++
			width = max(width, run+1)
		} else {
			run = 0
		}
	}
	return strings.Repeat("`", width)
}

// SanitizeNoticeText removes terminal controls while preserving lines.
func SanitizeNoticeText(text string) string {
	var b strings.Builder
	for _, r := range ansi.Strip(text) {
		switch {
		case r == '\t':
			b.WriteString("  ")
		case r == '\n' || (r >= ' ' && r != 0x7f):
			b.WriteRune(r)
		}
	}
	return b.String()
}

// NoticeOutput returns the whole sanitized body, including any truncation
// hint, but never a result hint alone.
func NoticeOutput(body string) (string, bool) {
	clean := SanitizeNoticeText(body)
	if strings.HasPrefix(clean, "Output") || strings.Contains(clean, "\nOutput") {
		return clean, true
	}
	return "", false
}
