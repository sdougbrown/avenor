package permission

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// TestRespondHoldsTheOptionToItsOwnTerms covers the option's own conditions: an
// option the request marks as needing a message is refused without one, so the
// answer carries what the model is promised to read.
func TestRespondHoldsTheOptionToItsOwnTerms(t *testing.T) {
	base := filepath.Join(t.TempDir(), "run.env.perm")
	request := `{"request_id":"1","options":[
		{"optionId":"allow","kind":"allow","requiresMessage":true},
		{"optionId":"deny","kind":"reject"}]}`
	if err := os.WriteFile(base+".req", []byte(request), 0o600); err != nil {
		t.Fatalf("publish request: %v", err)
	}

	if err := Respond(base, Response{OptionID: "allow"}); !errors.Is(err, ErrMessageRequired) {
		t.Fatalf("answer without the message it requires = %v, want ErrMessageRequired", err)
	}
	if _, err := os.Stat(base + ".req.response"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a refused answer left a response behind: %v", err)
	}

	if err := Respond(base, Response{OptionID: "allow", Message: "because"}); err != nil {
		t.Fatalf("answer with its message: %v", err)
	}
	// The same option answered again is a response that already exists.
	if err := Respond(base, Response{OptionID: "allow", Message: "again"}); !errors.Is(err, ErrResponseExists) {
		t.Fatalf("second answer = %v, want ErrResponseExists", err)
	}
}
