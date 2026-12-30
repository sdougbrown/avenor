package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestBridgeFlags(t *testing.T) {
	for _, tc := range []struct {
		flags []string
		want  string
	}{
		{[]string{"--host", "unknown"}, "--host"},
		{[]string{"--no-autostart"}, "--no-autostart requires --supervisor-socket"},
		{[]string{"--mcp-launch-wrapper-policy", t.TempDir() + "/missing"}, "launch wrapper policy"},
		{[]string{"--max-wait=-1s"}, "--max-wait"},
	} {
		var out, diagnostic bytes.Buffer
		if code := runDeclared(append([]string{"bridge"}, tc.flags...), &out, &diagnostic); code == 0 || out.Len() != 0 || !strings.Contains(diagnostic.String(), tc.want) {
			t.Errorf("%v: code=%d stdout=%q stderr=%q", tc.flags, code, out.String(), diagnostic.String())
		}
	}
}

func TestBridgeProcess(t *testing.T) {
	if os.Getenv("AVENOR_TEST_BRIDGE_CHILD") == "1" {
		os.Exit(runDeclared([]string{"bridge", "--host", "pi"}, os.Stdout, os.Stderr))
	}
	for _, mode := range []string{"EOF", "SIGTERM"} {
		t.Run(mode, func(t *testing.T) {
			if mode == "SIGTERM" && runtime.GOOS == "windows" {
				t.Skip("SIGTERM is Unix-only")
			}
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestBridgeProcess$")
			cmd.Env = append(os.Environ(), "AVENOR_TEST_BRIDGE_CHILD=1", "AVENOR_MCP_LAUNCH_WRAPPER_POLICY=", "XDG_CONFIG_HOME="+t.TempDir())
			cmd.Stderr = os.Stderr
			in, err := cmd.StdinPipe()
			if err != nil {
				t.Fatal(err)
			}
			out, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err = cmd.Start(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if cmd.ProcessState == nil {
					_ = cmd.Process.Kill()
					_ = cmd.Wait()
				}
			})
			fmt.Fprintln(in, `{"jsonrpc":"2.0","id":1,"method":"bridge.init","params":{"host":"pi","protocol_version":1}}`)
			var res struct{ Result struct{ Host string } }
			if err = json.NewDecoder(out).Decode(&res); err != nil || res.Result.Host != "pi" {
				t.Fatalf("init: %+v, %v", res, err)
			}
			if mode == "EOF" {
				err = in.Close()
			} else {
				err = cmd.Process.Signal(syscall.SIGTERM)
			}
			if err != nil {
				t.Fatal(err)
			}
			if err = cmd.Wait(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
