package escalationbridge

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

// ParseDuration parses a contract duration: a positive whole number followed
// by s, m, or h (case-insensitive), for example 30s, 5m, or 1h.
func ParseDuration(text string) (time.Duration, error) {
	if text == "" {
		return 0, fmt.Errorf("empty duration")
	}
	unit := strings.ToLower(text[len(text)-1:])
	amount := text[:len(text)-1]
	var multiplier int64
	switch unit {
	case "s":
		multiplier = int64(time.Second)
	case "m":
		multiplier = int64(time.Minute)
	case "h":
		multiplier = int64(time.Hour)
	default:
		return 0, fmt.Errorf("invalid duration %q (expected e.g. 30s, 5m, 1h)", text)
	}
	if amount == "" {
		return 0, fmt.Errorf("invalid duration %q (expected e.g. 30s, 5m, 1h)", text)
	}
	for i := 0; i < len(amount); i++ {
		if amount[i] < '0' || amount[i] > '9' {
			return 0, fmt.Errorf("invalid duration %q (expected e.g. 30s, 5m, 1h)", text)
		}
	}
	value, err := strconv.ParseInt(amount, 10, 64)
	if err != nil || value <= 0 || value > math.MaxInt64/multiplier {
		return 0, fmt.Errorf("invalid duration %q (expected e.g. 30s, 5m, 1h)", text)
	}
	return time.Duration(value * multiplier), nil
}
