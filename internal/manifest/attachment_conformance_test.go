package manifest

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
)

type conformance struct {
	Cases []struct {
		Name          string          `json:"name"`
		Input         AttachmentInput `json:"input"`
		Valid         bool            `json:"valid"`
		ErrorContains string          `json:"errorContains"`
	} `json:"cases"`
}

// loadConformance reads the shared manifest attachment fixture.
func loadConformance(t *testing.T) conformance {
	t.Helper()
	data, err := os.ReadFile("../../schemas/manifest_attachment.conformance.json")
	if err != nil {
		t.Fatalf("read conformance fixture: %v", err)
	}
	var c conformance
	if err := json.Unmarshal(data, &c); err != nil {
		t.Fatalf("parse conformance fixture: %v", err)
	}
	if len(c.Cases) == 0 {
		t.Fatal("conformance fixture missing cases")
	}
	return c
}

// TestConformanceAttachment drives ValidateAttachment over the shared fixture.
func TestConformanceAttachment(t *testing.T) {
	for _, c := range loadConformance(t).Cases {
		t.Run(c.Name, func(t *testing.T) {
			err := ValidateAttachment(c.Input)
			if (err == nil) != c.Valid {
				t.Fatalf("ValidateAttachment(%+v) error = %v, want valid=%v", c.Input, err, c.Valid)
			}
			if c.ErrorContains != "" && (err == nil || !strings.Contains(err.Error(), c.ErrorContains)) {
				t.Fatalf("ValidateAttachment(%+v) error = %v, want it to contain %q", c.Input, err, c.ErrorContains)
			}
		})
	}
}
