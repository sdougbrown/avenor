package mcpserver

import (
	"context"
	"encoding/json"
	"testing"
)

func TestShutdownEmptyCleanedUpMarshalsAsArray(t *testing.T) {
	core, err := NewCore(CoreOptions{NoAutostart: true, ControlClient: &fakeClient{}})
	if err != nil {
		t.Fatal(err)
	}
	defer core.Close()
	res, err := core.ExecuteTool(context.Background(), "shutdown", json.RawMessage(`{}`), CallContext{})
	if err != nil {
		t.Fatal(err)
	}
	if res.IsError {
		t.Fatalf("shutdown failed: %+v", res)
	}
	raw, err := json.Marshal(res.Structured)
	if err != nil {
		t.Fatal(err)
	}
	var decoded struct {
		CleanedUp json.RawMessage `json:"cleaned_up"`
	}
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	if string(decoded.CleanedUp) != "[]" {
		t.Fatalf("cleaned_up = %s, want []", decoded.CleanedUp)
	}
}
