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
	"regexp"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/sdougbrown/avenor/internal/brokeradmin"
	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/stable"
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
	var cfg brokeradmin.Config
	var client brokeradmin.ClientConfig
	initHub := func() {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		check(err)
		addr := ln.Addr().String()
		check(ln.Close())
		if out, err := command("broker", "init", "--force", "--addr", addr, "--socket", filepath.Join(home, "hub.sock")).CombinedOutput(); err != nil {
			t.Fatalf("init: %v %s", err, out)
		}
		cfg, err = brokeradmin.Load(profile)
		check(err)
		client, err = brokeradmin.LoadClient(clientPath)
		check(err)
	}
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
	start := func(retryBind bool) func() {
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
				if retryBind && strings.Contains(log.String(), "address already in use") {
					return nil
				}
				t.Fatalf("hub exited: %v %s", err, log.String())
			case <-tick.C:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
	}
	// broker init rejects port zero. Retry a lost bind only before linking the branch.
	var stop func()
	for attempt := 1; stop == nil; attempt++ {
		initHub()
		stop = start(attempt < 3)
	}
	socket := filepath.Join(home, "branch.sock")
	sup := stable.NewSupervisor(stable.Config{
		ControlSocket:       socket,
		BrokerParentURL:     client.BrokerURL,
		BrokerParentToken:   client.NodeToken,
		BrokerParentRefresh: 100 * time.Millisecond,
		TombstoneFile:       filepath.Join(home, "tombstone"),
	})
	done := make(chan struct{})
	go func() {
		defer close(done)
		if code := sup.Run(); code != 0 {
			t.Errorf("branch exit: %d", code)
		}
	}()
	t.Cleanup(func() {
		_ = sup.Shutdown("graceful")
		select {
		case <-done:
		case <-ctx.Done():
			t.Error("branch shutdown timed out")
		}
	})
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	var branch string
	for branch == "" {
		data, err := os.ReadFile(stable.BrokerURLPath(socket))
		if err == nil {
			branch = strings.TrimSpace(string(data))
			break
		}
		select {
		case <-done:
			t.Fatal("branch exited before publishing URL")
		case <-ctx.Done():
			t.Fatalf("waiting for branch URL: %v (last read: %v)", ctx.Err(), err)
		case <-tick.C:
		}
	}
	endpoint := func(id string) string {
		if id == "bob" {
			return client.BrokerURL
		}
		return branch
	}
	peer := func(id, path, fields string, status int) string {
		t.Helper()
		body := fmt.Sprintf(`{"run_id":%q,"token":%q,%s}`, id, id+"-test", fields)
		req, err := http.NewRequestWithContext(ctx, "POST", endpoint(id)+path, strings.NewReader(body))
		check(err)
		if id == "bob" {
			req.Header.Set("Authorization", "Bearer "+client.NodeToken)
		}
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
	register := func(id, session string) {
		peer(id, "/register", fmt.Sprintf(`"peer":true,"backend":"pi","session_id":%q`, session), 200)
	}
	register("bob", "web")
	// Native descendant sessions are summaries, not live tell targets at the hub.
	peer("alice", "/register", `"peer":true`, 200)
	call := func(id, action, name string, args ...string) string {
		t.Helper()
		cmd := command(append([]string{"group", "--action", action, "--group", name}, args...)...)
		url, token := endpoint(id), id+"-test"
		cmd.Env = []string{"HOME=" + home, "AVENOR_BROKER_URL=" + url, "AVENOR_RUN_ID=" + id, "AVENOR_BROKER_TOKEN=" + token}
		out, err := cmd.CombinedOutput()
		var result struct{ Outcome string }
		if err != nil || json.Unmarshal(out, &result) != nil || (result.Outcome != "ok" && result.Outcome != "version_conflict") {
			t.Fatalf("%s %s: %v %s", id, action, err, out)
		}
		return string(out)
	}
	call("alice", "join", "orders", "--summary=plan")
	call("alice", "post", "orders", "--message=seed")
	post := call("alice", "post", "orders", "--message=handoff", "--notify=bob")
	msgs := peer("bob", "/poll-control", `"agent_only":true`, 200)
	cursor := regexp.MustCompile(`after_seq=([0-9]+)`).FindStringSubmatch(msgs)
	if len(cursor) != 2 || cursor[1] != "1" {
		t.Fatalf("notice: %v %s", msgs, post)
	}
	if got := call("bob", "read", "orders", "--after-seq="+cursor[1]); !strings.Contains(got, "handoff") || strings.Contains(got, "seed") {
		t.Fatal(got)
	}
	call("bob", "join", "orders", "--role=web")
	call("alice", "update", "orders", "--summary=api", "--expected-version=1")
	if raw := peer("bob", "/groups/orders/summary", `"summary":"web","expected_version":1`, 409); !strings.Contains(raw, "version-conflict") {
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
	register("local", "api")
	call("local", "join", "private", "--scope=local")
	type identities struct{ alice, bob string }
	verify := func(want identities) identities {
		list, err := observe("")
		check(err)
		if bytes.Contains(list, []byte("private")) || !bytes.Contains(list, []byte("orders")) {
			t.Fatal(string(list))
		}
		for {
			data, err := observe("/orders/posts")
			check(err)
			var read struct {
				Group messaging.GroupSummary
				Posts []messaging.GroupPost
			}
			check(json.Unmarshal(data, &read))
			g := read.Group
			if g.Summary != "api+web" || g.SummaryVersion != 3 || len(read.Posts) != 2 || read.Posts[0].Body != "seed" || read.Posts[1].Body != "handoff" || len(g.Members) != 2 {
				t.Fatal(string(data))
			}
			var got identities
			for _, m := range g.Members {
				if !m.Live {
					continue
				}
				switch {
				case strings.HasPrefix(m.RunID, "alice@"):
					got.alice = m.ConversationID
				case m.RunID == "bob" && m.Role == "web":
					got.bob = m.ConversationID
				}
			}
			if got.alice != "" && got.bob != "" && (want == (identities{}) || got == want) {
				return got
			}
			select {
			case <-ctx.Done():
				t.Fatalf("waiting for both live peers %+v: %s", want, data)
			case <-tick.C:
			}
		}
	}
	before := verify(identities{})
	stop()
	t.Setenv("XDG_STATE_HOME", home)
	snapshot, err := os.ReadFile(brokerGroupsSnapshotPath(cfg))
	check(err)
	if bytes.Contains(snapshot, []byte("private")) || !bytes.Contains(snapshot, []byte("orders")) {
		t.Fatal(string(snapshot))
	}
	start(false)
	register("bob", "web")
	verify(before)
	restored := call("alice", "read", "orders")
	var result struct {
		Group messaging.GroupSummary
		Posts []messaging.GroupPost
	}
	check(json.Unmarshal([]byte(restored), &result))
	if !strings.Contains(result.Group.Summary, "api+web") || len(result.Posts) != 2 || !strings.Contains(result.Posts[0].Body, "seed") || !strings.Contains(result.Posts[1].Body, "handoff") {
		t.Fatal(restored)
	}
	register("extra", "api")
	register("reader", "reader")
	roster := func() []messaging.GroupMember {
		raw := call("reader", "read", "private", "--scope=local")
		var read struct{ Group messaging.GroupSummary }
		check(json.Unmarshal([]byte(raw), &read))
		if read.Group.Name != "private" || read.Group.Scope != "local" || read.Group.Members == nil {
			t.Fatal(raw)
		}
		return read.Group.Members
	}
	peer("local", "/retire", `"peer":true`, 200)
	if got := roster(); len(got) != 1 || got[0].RunID != "extra" || !got[0].Live {
		t.Fatalf("remaining route: %+v", got)
	}
	peer("extra", "/retire", `"peer":true`, 200)
	if got := roster(); len(got) != 0 {
		t.Fatalf("retired routes: %+v", got)
	}
}
