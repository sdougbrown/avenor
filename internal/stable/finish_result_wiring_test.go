package stable

import (
	"os"
	"regexp"
	"strings"
	"testing"
)

// TestPhaseAttemptResultsCarryTheFinishResult guards the supervisor's two
// PhaseAttemptResult constructions. Both copy the session result's fields by
// hand, and neither is reachable from a unit test without a full runtime, so a
// missing field would silently drop a finish result from every `avenor stable`
// run: phase.end would lose `result` and team.end would lose the member's row.
func TestPhaseAttemptResultsCarryTheFinishResult(t *testing.T) {
	data, err := os.ReadFile("supervisor.go")
	if err != nil {
		t.Fatalf("read supervisor.go: %v", err)
	}
	source := string(data)

	// Each construction that copies StopReason from a session result must also
	// carry that result, the way the CLI's direct path does.
	resultCopy := regexp.MustCompile(`(?s)(?P<build>(?:loop|team)runner\.PhaseAttemptResult\{[^}]*?StopReason:\s+result\.StopReason[^}]*?\})`)
	matches := resultCopy.FindAllString(source, -1)
	if len(matches) != 2 {
		t.Fatalf("found %d PhaseAttemptResult constructions copying a session result, want 2 (one loop, one team)", len(matches))
	}
	for _, build := range matches {
		// The field must carry the session result, not merely exist: a `Result:`
		// naming anything else (nil included) still drops it from the event.
		if !regexp.MustCompile(`Result:\s+result\.Result`).MatchString(build) {
			t.Errorf("a PhaseAttemptResult construction drops the session result's finish result:\n%s", build)
		}
	}
	for _, want := range []string{"looprunner.PhaseAttemptResult{", "teamrunner.PhaseAttemptResult{"} {
		if !strings.Contains(strings.Join(matches, "\n"), want) {
			t.Errorf("no construction covers %s", want)
		}
	}
}
