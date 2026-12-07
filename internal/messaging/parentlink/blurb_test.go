package parentlink

import (
	"testing"
	"time"

	"github.com/sdougbrown/avenor/internal/runtime/broker"
)

// adoptedBlurb polls the parent's adopted record for runID and returns its
// blurb state; want selects the state to wait for, "" for a cleared blurb.
func adoptedBlurb(t *testing.T, parent *branch, runID, want string) broker.SessionInfo {
	t.Helper()
	deadline := time.Now().Add(awaitDeadline)
	for {
		if st := parent.broker.GetRun(runID); st != nil {
			st.Mu.Lock()
			info := *st.Info
			st.Mu.Unlock()
			if info.WorkingOn == want {
				return info
			}
		}
		if time.Now().After(deadline) {
			if st := parent.broker.GetRun(runID); st != nil {
				st.Mu.Lock()
				defer st.Mu.Unlock()
				t.Fatalf("the adopted record never carried blurb %q: it shows %+v", want, *st.Info)
			}
			t.Fatalf("the adopted record for %q is gone", runID)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestDescendantBlurbTravelsWithTheClaim pins the propagation a parent-level
// search needs: a run's working-on blurb rides every claim the owning branch
// publishes, so the adopted record at the parent carries what the run last
// published — a clear included — and a parent-level peers read matches a
// child-branch peer by blurb the way it already matches by label.
func TestDescendantBlurbTravelsWithTheClaim(t *testing.T) {
	parent := startBranch(t, "")
	child := startBranch(t, parent.url(), "run-x")
	key := child.key("run-x")
	awaitRegistered(t, parent, key)

	if _, err := child.broker.SetWorkingOn("run-x", "refactoring the auth flow"); err != nil {
		t.Fatalf("publish blurb: %v", err)
	}
	info := adoptedBlurb(t, parent, key, "refactoring the auth flow")
	if info.WorkingOnAt <= 0 {
		t.Fatalf("adopted blurb carries no stamp: %+v", info)
	}

	// A clear travels too: the parent's record shows no blurb and no stamp,
	// so a cleared blurb cannot linger as stale work. The clear rides the
	// same claim cycle; a claim publication that coalesced with the publish
	// still converges on the next one, so this waits like any listing read.
	if _, err := child.broker.SetWorkingOn("run-x", ""); err != nil {
		t.Fatalf("clear blurb: %v", err)
	}
	deadline := time.Now().Add(awaitDeadline)
	for {
		st := parent.broker.GetRun(key)
		if st != nil {
			st.Mu.Lock()
			info := *st.Info
			st.Mu.Unlock()
			if info.WorkingOn == "" && info.WorkingOnAt == 0 {
				break
			}
		}
		if time.Now().After(deadline) {
			claims := child.broker.ParentRunClaims()
			st := parent.broker.GetRun(key)
			if st == nil {
				t.Fatalf("the adopted record for %q is gone", key)
			}
			st.Mu.Lock()
			defer st.Mu.Unlock()
			t.Fatalf("the adopted record never cleared: parent shows %+v, child claims %+v", *st.Info, claims)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
