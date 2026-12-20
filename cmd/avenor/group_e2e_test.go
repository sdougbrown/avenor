package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/sdougbrown/avenor/internal/brokeradmin"
	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/messaging/parentlink"
	"github.com/sdougbrown/avenor/internal/runtime/broker"
)

func TestGroupHubRestart(t *testing.T) {
	bin := os.Getenv("AVENOR_BINARY")
	if bin == "" {
		bin = buildAvenorBinary(t)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	t.Cleanup(cancel)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	home := t.TempDir()
	profile, clientPath := filepath.Join(home, "hub.json"), filepath.Join(home, "client.json")
	command := func(args ...string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, bin, args...)
		cmd.Env = []string{"HOME=" + home, "XDG_STATE_HOME=" + home, brokeradmin.EnvConfig + "=" + profile, brokeradmin.EnvClientConfig + "=" + clientPath}
		return cmd
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	check(err)
	addr := ln.Addr().String()
	check(ln.Close())
	if out, err := command("broker", "init", "--addr", addr, "--socket", filepath.Join(home, "hub.sock")).CombinedOutput(); err != nil {
		t.Fatalf("init: %v %s", err, out)
	}
	cfg, err := brokeradmin.Load(profile)
	check(err)
	client, err := brokeradmin.LoadClient(clientPath)
	check(err)
	observe := func(path string) ([]byte, error) {
		req, err := http.NewRequestWithContext(ctx, "GET", client.BrokerURL+"/groups"+path, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+cfg.ObserverToken)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()
		data, err := io.ReadAll(resp.Body)
		if resp.StatusCode != 200 {
			return nil, fmt.Errorf("%s: %s", resp.Status, data)
		}
		return data, err
	}
	start := func() func() {
		cmd := command("broker", "run")
		var log bytes.Buffer
		cmd.Stderr = &log
		check(cmd.Start())
		done := make(chan error, 1)
		go func() { done <- cmd.Wait() }()
		stopped := false
		stop := func() {
			if stopped {
				return
			}
			stopped = true
			_ = cmd.Process.Signal(syscall.SIGTERM)
			if err := <-done; err != nil {
				t.Errorf("stop: %v %s", err, log.String())
			}
		}
		t.Cleanup(stop)
		tick := time.NewTicker(20 * time.Millisecond)
		defer tick.Stop()
		for {
			if _, err := observe(""); err == nil {
				return stop
			}
			select {
			case err := <-done:
				stopped = true
				t.Fatalf("hub exited: %v %s", err, log.String())
			case <-tick.C:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
	}
	stop := start()
	b := broker.New("")
	b.ConfigureGroups(broker.GroupRoleLinkedBranch, "")
	check(b.Start())
	t.Cleanup(func() {
		if err := b.Stop(); err != nil {
			t.Error(err)
		}
	})
	_, _, err = b.EnsurePeerRun("alice")
	check(err)
	b.BindNativeSession("alice", "pi", "api")
	bob := func(path, fields string, status int) string {
		t.Helper()
		body := fmt.Sprintf(`{"run_id":"bob","token":"bob-test",%s}`, fields)
		req, err := http.NewRequestWithContext(ctx, "POST", client.BrokerURL+path, strings.NewReader(body))
		check(err)
		req.Header.Set("Authorization", "Bearer "+client.NodeToken)
		resp, err := http.DefaultClient.Do(req)
		check(err)
		defer resp.Body.Close()
		data, err := io.ReadAll(resp.Body)
		check(err)
		if resp.StatusCode != status {
			t.Fatalf("%s: %d %s", path, resp.StatusCode, data)
		}
		return string(data)
	}
	register := func() { bob("/register", `"peer":true,"backend":"pi","session_id":"web"`, 200) }
	register()
	link, err := parentlink.New(parentlink.Options{ChildID: "branch", ParentURL: client.BrokerURL, Token: client.NodeToken, Endpoint: "http://" + b.Addr(), Generation: b.Store().Generation, Runs: b.ParentRunClaims}, b.LocalMessenger())
	check(err)
	b.InstallParentLink(link, client.NodeToken, nil)
	b.SetMessenger(link)
	t.Cleanup(func() { _ = link.Close() })
	check(link.Start(ctx))
	call := func(id, action, name string, args ...string) string {
		t.Helper()
		cmd := command(append([]string{"group", "--action", action, "--group", name}, args...)...)
		url, token := client.BrokerURL, "bob-test"
		if id != "bob" {
			url, token = "http://"+b.Addr(), b.GetRun(id).Token
		}
		cmd.Env = []string{"HOME=" + home, "AVENOR_BROKER_URL=" + url, "AVENOR_RUN_ID=" + id, "AVENOR_BROKER_TOKEN=" + token}
		out, err := cmd.CombinedOutput()
		var result struct{ Outcome string }
		if err != nil || json.Unmarshal(out, &result) != nil || (result.Outcome != "ok" && result.Outcome != "version_conflict") {
			t.Fatalf("%s %s: %v %s", id, action, err, out)
		}
		return string(out)
	}
	call("alice", "join", "orders", "--summary=plan")
	post := call("alice", "post", "orders", "--message=handoff", "--notify=bob")
	msgs := bob("/poll-control", `"agent_only":true`, 200)
	if !strings.Contains(msgs, "after_seq=0") {
		t.Fatalf("notice: %v %s", msgs, post)
	}
	if got := call("bob", "read", "orders", "--after-seq=0"); !strings.Contains(got, "handoff") {
		t.Fatal(got)
	}
	call("bob", "join", "orders", "--role=web")
	call("alice", "update", "orders", "--summary=api", "--expected-version=1")
	if raw := bob("/groups/orders/summary", `"summary":"web","expected_version":1`, 409); !strings.Contains(raw, "version-conflict") {
		t.Fatal(raw)
	}
	stale := call("bob", "update", "orders", "--summary=web", "--expected-version=1")
	var conflict struct {
		Outcome string
		Version int    `json:"current_version"`
		Summary string `json:"current_summary"`
	}
	check(json.Unmarshal([]byte(stale), &conflict))
	if conflict.Outcome != "version_conflict" || conflict.Version != 2 || !strings.Contains(conflict.Summary, "<channel") || !strings.Contains(conflict.Summary, "api") {
		t.Fatal(stale)
	}
	call("bob", "update", "orders", "--summary=api+web", fmt.Sprintf("--expected-version=%d", conflict.Version))
	call("alice", "join", "private", "--scope=local")
	verify := func() string {
		list, err := observe("")
		check(err)
		if bytes.Contains(list, []byte("private")) || !bytes.Contains(list, []byte("orders")) {
			t.Fatal(string(list))
		}
		data, err := observe("/orders/posts")
		check(err)
		var read struct {
			Group messaging.GroupSummary
			Posts []messaging.GroupPost
		}
		check(json.Unmarshal(data, &read))
		g := read.Group
		if g.Summary != "api+web" || g.SummaryVersion != 3 || len(read.Posts) != 1 || read.Posts[0].Body != "handoff" || len(g.Members) != 2 {
			t.Fatal(string(data))
		}
		for _, m := range g.Members {
			if m.Role == "web" && m.Live && m.RunID == "bob" {
				return m.ConversationID
			}
		}
		t.Fatal(string(data))
		return ""
	}
	before := verify()
	stop()
	snapshot, err := os.ReadFile(filepath.Join(home, "avenor", "broker", "groups", "snapshot.json"))
	check(err)
	if bytes.Contains(snapshot, []byte("private")) || !bytes.Contains(snapshot, []byte("orders")) {
		t.Fatal(string(snapshot))
	}
	start()
	register()
	if after := verify(); after == "" || after != before {
		t.Fatalf("identity %q -> %q", before, after)
	}
	_, err = b.CreateRun("extra", "extra")
	check(err)
	b.BindNativeSession("extra", "pi", "api")
	_, err = b.CreateRun("reader", "reader")
	check(err)
	roster := func() []messaging.GroupMember {
		raw := call("reader", "read", "private", "--scope=local")
		var read struct{ Group messaging.GroupSummary }
		check(json.Unmarshal([]byte(raw), &read))
		if read.Group.Name != "private" || read.Group.Scope != "local" || read.Group.Members == nil {
			t.Fatal(raw)
		}
		return read.Group.Members
	}
	b.DeleteRun("alice")
	if got := roster(); len(got) != 1 || got[0].RunID != "extra" || !got[0].Live {
		t.Fatalf("remaining route: %+v", got)
	}
	b.DeleteRun("extra")
	if got := roster(); len(got) != 0 {
		t.Fatalf("retired routes: %+v", got)
	}
}
