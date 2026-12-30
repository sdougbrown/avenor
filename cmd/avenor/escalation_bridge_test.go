package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	clicontract "github.com/sdougbrown/cli-contract"
)

func escalationBridgeBaseArgs(dir, templatePath string) []string {
	return []string{
		"escalation-bridge",
		"--socket", filepath.Join(dir, "missing.sock"),
		"--workflow-id", "wf_1",
		"--webhook-url", "http://127.0.0.1:1/ask",
		"--decision-dir", filepath.Join(dir, "decisions"),
		"--template", templatePath,
	}
}

func TestEscalationBridgeRejectsBadDurations(t *testing.T) {
	dir := t.TempDir()
	templatePath := filepath.Join(dir, "template.json")
	if err := os.WriteFile(templatePath, []byte(`{"nodes":[]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	base := escalationBridgeBaseArgs(dir, templatePath)
	cases := []struct {
		name string
		flag string
		val  string
		want string
	}{
		{"wait without unit", "--wait", "5", "invalid duration"},
		{"wait zero", "--wait", "0s", "invalid duration"},
		{"wait negative", "--wait", "-5m", "invalid duration"},
		{"gate timeout bad", "--gate-timeout", "1.5s", "invalid duration"},
		{"poll garbage", "--poll", "lots", "invalid duration"},
		{"wait empty", "--wait", "", "empty duration"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			args := append(append([]string{}, base...), tc.flag, tc.val)
			code := runDeclared(args, &stdout, &stderr)
			if code != 2 {
				t.Fatalf("exit = %d, want 2; stderr: %s", code, stderr.String())
			}
			if !strings.Contains(stderr.String(), tc.want) {
				t.Fatalf("stderr = %q, want %q", stderr.String(), tc.want)
			}
			if stdout.Len() != 0 {
				t.Fatalf("stdout = %q, want empty", stdout.String())
			}
		})
	}
}

func TestEscalationBridgeMissingRequiredArgsExits2(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := runDeclared([]string{"escalation-bridge", "--socket", "/tmp/s.sock"}, &stdout, &stderr)
	if code != 2 {
		t.Fatalf("exit = %d, want 2; stderr: %s", code, stderr.String())
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout = %q, want empty", stdout.String())
	}
}

func TestEscalationBridgeHelpListsFlags(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := runDeclared([]string{"escalation-bridge", "--help"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit = %d, want 0; stderr: %s", code, stderr.String())
	}
	for _, flag := range []string{"--socket", "--workflow-id", "--webhook-url", "--decision-dir", "--template", "--wait", "--gate-timeout", "--poll"} {
		if !strings.Contains(stdout.String(), flag) {
			t.Errorf("help missing %s: %s", flag, stdout.String())
		}
	}
}

func TestEscalationBridgeOptionsParsing(t *testing.T) {
	inv := clicontract.Invocation{
		Flags: map[string]string{
			"socket":       "/tmp/s.sock",
			"workflow-id":  "wf_1",
			"webhook-url":  "http://127.0.0.1:1/ask",
			"decision-dir": "/tmp/decisions",
			"template":     "/tmp/template.json",
			"wait":         "30s",
			"gate-timeout": "15m",
			"poll":         "2s",
		},
	}
	opts, err := escalationBridgeOptions(inv)
	if err != nil {
		t.Fatalf("escalationBridgeOptions: %v", err)
	}
	if opts.SocketPath != "/tmp/s.sock" || opts.WorkflowID != "wf_1" ||
		opts.WebhookURL != "http://127.0.0.1:1/ask" ||
		opts.DecisionDir != "/tmp/decisions" || opts.TemplatePath != "/tmp/template.json" {
		t.Fatalf("opts = %+v", opts)
	}
	if opts.Wait != 30*time.Second || opts.GateTimeout != 15*time.Minute || opts.Poll != 2*time.Second {
		t.Fatalf("durations = %v / %v / %v", opts.Wait, opts.GateTimeout, opts.Poll)
	}

	inv.Flags["wait"] = "5m"
	inv.Flags["gate-timeout"] = "1h"
	inv.Flags["poll"] = "3s"
	opts, err = escalationBridgeOptions(inv)
	if err != nil {
		t.Fatalf("escalationBridgeOptions(overrides): %v", err)
	}
	if opts.Wait != 5*time.Minute || opts.GateTimeout != time.Hour || opts.Poll != 3*time.Second {
		t.Fatalf("override durations = %v / %v / %v", opts.Wait, opts.GateTimeout, opts.Poll)
	}
}

func TestEscalationBridgeCanceledContextExits130(t *testing.T) {
	dir := t.TempDir()
	templatePath := filepath.Join(dir, "template.json")
	if err := os.WriteFile(templatePath, []byte(`{"nodes":[]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	inv := clicontract.Invocation{
		Flags: map[string]string{
			"socket":       filepath.Join(dir, "missing.sock"),
			"workflow-id":  "wf_1",
			"webhook-url":  "http://127.0.0.1:1/ask",
			"decision-dir": filepath.Join(dir, "decisions"),
			"template":     templatePath,
			"wait":         "30s",
			"gate-timeout": "15m",
			"poll":         "2s",
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	t.Run("startup error takes precedence", func(t *testing.T) {
		inv.Flags["template"] = filepath.Join(dir, "missing.json")
		defer func() { inv.Flags["template"] = templatePath }()
		var stderr bytes.Buffer
		_, err := handleEscalationBridge(ctx, inv, &stderr)
		if err == nil || !strings.Contains(err.Error(), "read template") || stderr.Len() != 0 {
			t.Fatalf("err = %v, stderr = %q", err, stderr.String())
		}
	})
	var stderr bytes.Buffer
	result, err := handleEscalationBridge(ctx, inv, &stderr)
	if stderr.String() != "bridge: interrupted\n" {
		t.Fatalf("stderr = %q", stderr.String())
	}
	if err != nil {
		t.Fatalf("handleEscalationBridge: %v", err)
	}
	code, ok := result.(exitCode)
	if !ok || code != 130 {
		t.Fatalf("result = %#v, want exitCode(130)", result)
	}
}

func TestEscalationBridgeRefusesWritableDecisionDir(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX permission bits")
	}
	dir := t.TempDir()
	templatePath := filepath.Join(dir, "template.json")
	if err := os.WriteFile(templatePath, []byte(`{"nodes":[]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	decisions := filepath.Join(dir, "decisions")
	if err := os.MkdirAll(decisions, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(decisions, 0o775); err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	code := runDeclared(escalationBridgeBaseArgs(dir, templatePath), &stdout, &stderr)
	if code != 1 {
		t.Fatalf("exit = %d, want 1; stderr: %s", code, stderr.String())
	}
	if !strings.Contains(stderr.String(), "must not be group- or other-writable") {
		t.Fatalf("stderr = %q", stderr.String())
	}
}
