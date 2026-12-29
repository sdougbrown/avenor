package main

import (
	"bytes"
	"encoding/json"
	"slices"
	"testing"
)

type renderedFeed struct {
	Version int `json:"version"`
	Feeds   map[string]struct {
		Command []string          `json:"command"`
		Env     map[string]string `json:"env"`
	} `json:"feeds"`
}

type renderedTool struct {
	Command []string          `json:"command"`
	Env     map[string]string `json:"env"`
	Timeout string            `json:"timeout"`
	Schema  struct {
		Properties map[string]any `json:"properties"`
		Required   []string       `json:"required"`
	} `json:"inputSchema"`
	Bindings []struct {
		Property string `json:"property"`
		Style    string `json:"style"`
		Flag     string `json:"flag"`
	} `json:"bindings"`
}

type renderedRegistry struct {
	Version int                     `json:"version"`
	Tools   map[string]renderedTool `json:"tools"`
}

// renderManifest runs one manifest verb and returns its raw stdout.
func renderManifest(t *testing.T, args ...string) []byte {
	t.Helper()
	var stdout, stderr bytes.Buffer
	if code := runDeclared(append([]string{"manifest"}, args...), &stdout, &stderr); code != 0 {
		t.Fatalf("manifest %v exit = %d, stderr = %s", args, code, &stderr)
	}
	return stdout.Bytes()
}

func decodeFeed(t *testing.T, data []byte) renderedFeed {
	t.Helper()
	var feed renderedFeed
	if err := json.Unmarshal(data, &feed); err != nil {
		t.Fatalf("feed is not valid JSON: %v\n%s", err, data)
	}
	if feed.Version != 1 {
		t.Fatalf("feed version = %d, want 1", feed.Version)
	}
	return feed
}

func decodeRegistry(t *testing.T, data []byte) renderedRegistry {
	t.Helper()
	var registry renderedRegistry
	if err := json.Unmarshal(data, &registry); err != nil {
		t.Fatalf("registry is not valid JSON: %v\n%s", err, data)
	}
	if registry.Version != 1 {
		t.Fatalf("registry version = %d, want 1", registry.Version)
	}
	return registry
}

func sortedToolNames(registry renderedRegistry) []string {
	names := make([]string, 0, len(registry.Tools))
	for name := range registry.Tools {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

func hasBinding(tool renderedTool, property string) bool {
	for _, binding := range tool.Bindings {
		if binding.Property == property {
			return true
		}
	}
	return false
}
