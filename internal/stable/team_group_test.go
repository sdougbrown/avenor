package stable

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/messaging/localhttp"
	"github.com/sdougbrown/avenor/internal/messaging/parentlink"
	"github.com/sdougbrown/avenor/internal/phaseconfig"
	"github.com/sdougbrown/avenor/internal/runtime"
	"github.com/sdougbrown/avenor/internal/runtime/broker"
	"github.com/sdougbrown/avenor/internal/teamrunner"
)

type groupProvider struct {
	*stableDeferredProvider
	coordinate func(string)
}

func (p *groupProvider) Prompt(ctx context.Context, id, prompt string) error {
	p.coordinate(prompt)
	return p.stableDeferredProvider.Prompt(ctx, id, prompt)
}

func teamGroupBroker(t *testing.T, role broker.GroupBrokerRole) *broker.Broker {
	t.Helper()
	b := broker.New("")
	b.ConfigureGroups(role, "")
	if err := b.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Stop() })
	return b
}

func linkTeamBroker(t *testing.T, b *broker.Broker) *broker.Broker {
	t.Helper()
	hub := teamGroupBroker(t, broker.GroupRoleHub)
	token := broker.MakeToken()
	registry, err := parentlink.New(parentlink.Options{Generation: hub.Store().Generation}, hub.LocalMessenger())
	if err != nil {
		t.Fatal(err)
	}
	hub.InstallParentLink(registry, token, nil)
	hub.SetMessenger(registry)
	link, err := parentlink.New(parentlink.Options{ChildID: "branch", ParentURL: hub.URL(), Endpoint: b.URL(), Token: token, Generation: b.Store().Generation, Runs: b.ParentRunClaims}, b.LocalMessenger())
	if err != nil {
		t.Fatal(err)
	}
	b.InstallParentLink(link, token, nil)
	b.SetMessenger(link)
	t.Cleanup(func() { link.Close() })
	return hub
}

func TestTeamGroupExchange(t *testing.T) {
	for _, mode := range []string{"standalone", "linked", "disabled"} {
		t.Run(mode, func(t *testing.T) {
			role := broker.GroupRoleStandalone
			if mode == "linked" {
				role = broker.GroupRoleLinkedBranch
			}
			b := teamGroupBroker(t, role)
			var hub *broker.Broker
			if mode == "linked" {
				hub = linkTeamBroker(t, b)
			}
			sup := newTestSupervisor(t, Config{MaxRuntimes: 1})
			sup.broker = b
			child := &childRuntime{id: "rt_team", label: "team", dir: t.TempDir(), eventWriter: stableTestSink{}, done: make(chan struct{}), promptCh: make(chan struct{}, 1), cancelFn: func() {}, runID: sup.runID}
			registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: workflowAttemptClass})
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			check := func(b *broker.Broker, id, token, name, action string, m messaging.GroupMutation, status int) string {
				client, err := localhttp.New(b.Addr(), messaging.LocalCredentials{RunID: id, Token: token})
				if err != nil {
					t.Error(err)
					return ""
				}
				if mode != "linked" || action != "join" {
					m.Scope = b.LocalGroupScope()
				}
				r, err := client.Group(ctx, messaging.GroupRequest{Group: name, Action: action, GroupMutation: m})
				if err != nil || r.Status != status {
					t.Errorf("%s: %d %s %v", action, r.Status, r.Body, err)
				}
				return string(r.Body)
			}
			absent := func(b *broker.Broker, name string) {
				token, err := b.CreateRun("reader", "reader")
				if err != nil {
					t.Error(err)
					return
				}
				check(b, "reader", token, name, "read", messaging.GroupMutation{}, 404)
			}
			joined := make(chan runtime.StartOptions, 1)
			posted := make(chan struct{})
			var finalGroup string
			cfg := &teamrunner.TeamConfig{Group: mode != "disabled", Team: []phaseconfig.Phase{{Name: "alice", Prompt: "alice"}, {Name: "bob", Prompt: "bob"}}, Post: []phaseconfig.Phase{{Name: "review", Prompt: "review"}}}
			calls := make(chan string, 3)
			sup.newProviderFunc = func(o runtime.StartOptions, _ string) (runtime.Provider, error) {
				id := "conv-" + broker.MakeToken()
				p := &stableDeferredProvider{provisionalID: "agy-pending-" + id, realID: id, backend: "agy", events: deferredStartEndEvents(id, nil)}
				return &groupProvider{p, func(prompt string) {
					phase := strings.Fields(prompt)[0]
					calls <- phase
					if !cfg.Group {
						if o.MessagingOn || o.Messaging != nil || o.RuntimeID != child.id || o.Label != child.label {
							t.Error("unexpected messaging overrides")
						}
						return
					}
					if phase != o.Label || o.Broker != b || !o.MessagingOn || o.Messaging == nil || !*o.Messaging || !strings.Contains(prompt, `scope="local"`) {
						t.Errorf("bad start for %s", phase)
					}
					name := regexp.MustCompile(`team-[a-f0-9]{12}`).FindString(prompt)
					call := func(action string, m messaging.GroupMutation) string {
						return check(b, o.RuntimeID, o.BrokerToken, name, action, m, 200)
					}
					switch phase {
					case "bob":
						call("join", messaging.GroupMutation{Role: &phase})
						joined <- o
						select {
						case <-posted:
						case <-ctx.Done():
							t.Error(ctx.Err())
							return
						}
						messages, err := b.DrainAgentMessages(o.RuntimeID, 10)
						if err != nil || len(messages) != 1 || !strings.Contains(string(messages[0].Payload), name) {
							t.Errorf("notification: %+v %v", messages, err)
						}
					case "alice":
						defer close(posted)
						select {
						case peer := <-joined:
							if peer.RuntimeID == o.RuntimeID || peer.BrokerToken == o.BrokerToken {
								t.Error("shared credentials")
							}
						case <-ctx.Done():
							t.Error(ctx.Err())
							return
						}
						call("join", messaging.GroupMutation{Role: &phase})
						summary := "agreed"
						v := uint64(0)
						call("summary", messaging.GroupMutation{Summary: &summary, ExpectedVersion: &v})
						call("posts", messaging.GroupMutation{Body: "handoff", Notify: []string{"bob"}})
					case "review":
						finalGroup = name
						log := call("read", messaging.GroupMutation{})
						if !strings.Contains(log, "agreed") || !strings.Contains(log, "handoff") {
							t.Error(log)
						}
						if hub != nil {
							absent(hub, name)
						}
					}
				}}, nil
			}
			sup.runTeamChild(ctx, child, cfg, 0, 0, "", "", "", "", "", "agy")
			if len(calls) != 3 {
				t.Fatalf("got %d phases", len(calls))
			}
			if cfg.Group {
				absent(b, finalGroup)
			}
		})
	}
}

func TestTeamGroupFreshRetryRetiresPreviousRun(t *testing.T) {
	sup := newTestSupervisor(t, Config{MaxRuntimes: 1})
	b := teamGroupBroker(t, broker.GroupRoleStandalone)
	sup.broker = b
	child := &childRuntime{id: "rt_team", label: "team", dir: t.TempDir(), eventWriter: stableTestSink{}, done: make(chan struct{}), promptCh: make(chan struct{}, 1), cancelFn: func() {}, runID: sup.runID}
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: workflowAttemptClass})
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	ready := make(chan string, 1)
	delivered := make(chan struct{})
	var first string
	sup.newProviderFunc = func(o runtime.StartOptions, _ string) (runtime.Provider, error) {
		id := "conv-" + broker.MakeToken()
		p := &stableDeferredProvider{provisionalID: "agy-pending-" + id, realID: id, backend: "agy", events: deferredStartEndEvents(id, nil)}
		if o.Label == "alice" {
			if first == "" {
				first = o.RuntimeID
				p.events[1].event.Fields["stop_reason"] = "error"
				return p, nil
			}
			return &groupProvider{p, func(string) {
				if first == o.RuntimeID || b.GetRun(first) != nil {
					t.Error("failed attempt still live")
				}
				ready <- o.RuntimeID
				select {
				case <-delivered:
				case <-ctx.Done():
					t.Error(ctx.Err())
				}
			}}, nil
		}
		return &groupProvider{p, func(prompt string) {
			defer close(delivered)
			var target string
			select {
			case target = <-ready:
			case <-ctx.Done():
				t.Error(ctx.Err())
				return
			}
			client, err := localhttp.New(b.Addr(), messaging.LocalCredentials{RunID: o.RuntimeID, Token: o.BrokerToken})
			if err != nil {
				t.Error(err)
				return
			}
			name := regexp.MustCompile(`team-[a-f0-9]{12}`).FindString(prompt)
			r, err := client.Group(ctx, messaging.GroupRequest{Action: "posts", Group: name, GroupMutation: messaging.GroupMutation{Scope: "local", Body: "retry handoff", Notify: []string{"alice"}}})
			if err != nil || r.Status != 200 || !strings.Contains(string(r.Body), `"outcome":"sent"`) {
				t.Errorf("notify: %s %v", r.Body, err)
			}
			msgs, err := b.DrainAgentMessages(target, 10)
			if err != nil || len(msgs) != 1 || !strings.Contains(string(msgs[0].Payload), name) {
				t.Errorf("retry delivery: %+v %v", msgs, err)
			}
		}}, nil
	}
	cfg := &teamrunner.TeamConfig{Group: true, Team: []phaseconfig.Phase{{Name: "alice", Prompt: "a"}, {Name: "bob", Prompt: "b"}}}
	sup.runTeamChild(ctx, child, cfg, 0, 1, "", "", "", "", "", "agy")
	select {
	case <-delivered:
	default:
		t.Fatal("bob did not post")
	}
}

func TestTeamGroupNudgeReusesAdoptedSession(t *testing.T) {
	sup := newTestSupervisor(t, Config{MaxRuntimes: 1})
	sup.broker = teamGroupBroker(t, broker.GroupRoleStandalone)
	child := &childRuntime{id: "rt_team", label: "team", dir: t.TempDir(), eventWriter: stableTestSink{}, done: make(chan struct{}), promptCh: make(chan struct{}, 1), cancelFn: func() {}, runID: sup.runID}
	registerSyntheticChild(t, sup, child, testLifecycleOptions{exec: execStarting, class: workflowAttemptClass})
	var launches []runtime.StartOptions
	sup.newProviderFunc = func(o runtime.StartOptions, _ string) (runtime.Provider, error) {
		launches = append(launches, o)
		id := "agy-pending-1"
		if len(launches) == 2 {
			id = "conv-team"
			if err := os.WriteFile(filepath.Join(child.dir, "done"), []byte("ok"), 0600); err != nil {
				t.Error(err)
			}
		}
		return &stableDeferredProvider{provisionalID: id, realID: "conv-team", backend: "agy", events: deferredStartEndEvents("conv-team", nil)}, nil
	}
	cfg := &teamrunner.TeamConfig{Group: true, Team: []phaseconfig.Phase{{Name: "alice", Prompt: "work", Requires: phaseconfig.PhaseRequirements{Files: []string{"done"}}}}}
	sup.runTeamChild(t.Context(), child, cfg, 0, 0, "", "", "", "", "", "agy")
	if len(launches) != 2 || launches[0].RuntimeID != launches[1].RuntimeID || launches[0].BrokerToken != launches[1].BrokerToken {
		t.Fatalf("expected one identity across two launches, got %d launches", len(launches))
	}
}
