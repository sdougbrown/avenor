package escalationbridge

import (
	"testing"
	"time"
)

func TestParseDuration(t *testing.T) {
	valid := map[string]time.Duration{
		"30s": 30 * time.Second,
		"5m":  5 * time.Minute,
		"1h":  time.Hour,
		"5M":  5 * time.Minute,
		"1H":  time.Hour,
	}
	for input, want := range valid {
		got, err := ParseDuration(input)
		if err != nil {
			t.Errorf("ParseDuration(%q) error: %v", input, err)
			continue
		}
		if got != want {
			t.Errorf("ParseDuration(%q) = %v, want %v", input, got, want)
		}
	}
}

func TestParseDurationRejectsInvalid(t *testing.T) {
	for _, input := range []string{
		"", "30", "30x", "m5", "-5m", "+5s", "0s", "0m", "0h",
		"1.5s", " 30s", "30 s", "999999999999999999999999s",
	} {
		if got, err := ParseDuration(input); err == nil {
			t.Errorf("ParseDuration(%q) = %v, want error", input, got)
		}
	}
}
