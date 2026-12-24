package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/sdougbrown/avenor/client"
	"sync"

	"github.com/sdougbrown/avenor/internal/appdir"
	"github.com/sdougbrown/avenor/internal/brokeradmin"
	"github.com/sdougbrown/avenor/internal/feed"
	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/peeridentity"
	"github.com/sdougbrown/avenor/internal/runtime"
	"github.com/sdougbrown/avenor/internal/supervisor"
	"github.com/sdougbrown/cli-contract"
)

// feedCommand declares the broker feed surface.
func feedCommand() *clicontract.Command {
	return &clicontract.Command{Name: "feed", Short: "run a session feed", Subcommands: []*clicontract.Command{{
		Name: "broker", Short: "forward broker messages to a poo session",
		Flags: append(bindCoordinateFlags(),
			clicontract.Flag{Name: "broker-url", Kind: clicontract.String, Usage: "broker URL (default: $AVENOR_BROKER_URL)"},
			clicontract.Flag{Name: "run-id", Kind: clicontract.String, Usage: "broker run id (default: $AVENOR_RUN_ID)"},
			clicontract.Flag{Name: "token", Kind: clicontract.String, Usage: "broker token (default: $AVENOR_BROKER_TOKEN; prefer the environment to argv)"},
			clicontract.Flag{Name: "limit", Kind: clicontract.Int, Usage: "maximum messages per poll", Default: 8},
			clicontract.Flag{Name: "request-timeout", Kind: clicontract.Duration, Usage: "maximum poll duration", Default: 15 * time.Second},
			clicontract.Flag{Name: "lock-dir", Kind: clicontract.String, Usage: "feed lock directory"},
			clicontract.Flag{Name: "asks-dir", Kind: clicontract.String, Usage: "inbound ask claim directory"},
			clicontract.Flag{Name: "top-level", Kind: clicontract.Bool, Usage: "with bind coordinates, also register this session as a top-level peer on the node's hub using the client config and drain that inbox"},
		), Handle: handleFeedBroker,
	}, {
		Name:   "status",
		Short:  "stream the bound run set as poo view-feed data",
		Flags:  bindCoordinateFlags(),
		Handle: handleFeedStatus,
	}}}
}

// handleFeedBroker emits only feed records on stdout.
//
// The feed is the one attachment that binds. A session configured with the
// conversation's coordinates binds once, then serves the inbox with the
// credentials that bind returned. Every other consumer
// reads that binding instead of minting one, so the inbox and the registered
// commands always address the same run.
//
// A conversation that names no socket gets its own derived supervisor socket, and
// the feed is the one consumer allowed to start what it names: it starts the
// supervisor, serves the inbox through it, and stops it when the feed exits. A
// configured socket is attach-only for the same reason it always was — the
// supervisor behind it belongs to whoever configured it.
func handleFeedBroker(ctx context.Context, inv clicontract.Invocation, stderr io.Writer) (any, error) {
	brokerURL := orDefault(inv.Flags["broker-url"], os.Getenv(runtime.EnvBrokerURL))
	runID := orDefault(inv.Flags["run-id"], os.Getenv(runtime.EnvBrokerRunID))
	token := orDefault(inv.Flags["token"], os.Getenv(runtime.EnvBrokerToken))
	coords, requested, err := boundOptionalCoordinates(inv, "avenor feed broker", "broker-url", "run-id", "token")
	if err != nil {
		return nil, err
	}
	if requested {
		if coords.derived {
			lifecycle, err := startOwnedConversationSupervisor(coords)
			if err != nil {
				return nil, fmt.Errorf("avenor feed broker: start the conversation's supervisor at %s: %w", coords.socket, err)
			}
			// The supervisor serves this conversation for as long as the feed does.
			// Stopping it is the feed's last act on every exit route it can observe;
			// a lifecycle that attached to someone else's supervisor closes its
			// connection without shutting it down.
			defer func() {
				if closeErr := lifecycle.Close(); closeErr != nil {
					fmt.Fprintf(stderr, "avenor feed broker: stop the conversation's supervisor at %s: %v\n", coords.socket, closeErr)
				}
			}()
		}
		bound, err := bindConversation(ctx, coords)
		if err != nil {
			return nil, fmt.Errorf("avenor feed broker: %w", err)
		}
		brokerURL, runID, token = bound.BrokerURL, bound.RunID, bound.RunToken
	}
	if brokerURL == "" || runID == "" || token == "" {
		return nil, usageErrorf("avenor feed broker: broker URL, run id, and token are required")
	}
	lockDir := orDefault(inv.Flags["lock-dir"], feed.DefaultLockDir(appdir.StateHome()))
	signal.Ignore(syscall.SIGPIPE)
	ctx, stop := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	out := io.Writer(os.Stdout)
	topLevel := inv.Bools["top-level"]
	var topCfg brokeradmin.ClientConfig
	label := ""
	if topLevel {
		if !requested || coords.host == "" || coords.session == "" {
			return nil, usageErrorf("avenor feed broker: --top-level requires --bind-host and --bind-session (or their environment)")
		}
		if coords.host != "poo" {
			return nil, usageErrorf("avenor feed broker: --top-level currently supports --bind-host poo only")
		}
		cfg, ok, err := brokeradmin.LoadClientOptional(brokeradmin.DefaultClientConfigPath())
		if err != nil {
			return nil, fmt.Errorf("avenor feed broker: client config: %w", err)
		}
		if !ok {
			return nil, usageErrorf("avenor feed broker: --top-level needs a node client config; run `avenor broker enroll` first")
		}
		topCfg = cfg
		label = orDefault(os.Getenv("AVENOR_LABEL"), os.Getenv("AVENOR_SESSION_NAME"))
		if label == "" {
			label = coords.host + "-session"
		}
		out = &lockedWriter{w: os.Stdout}
	}
	// A bound poo conversation that handed over its observer socket publishes
	// its activity to that run while the inbox runs.
	socket := os.Getenv(envPooObserveSocket)
	if socket != "" && requested && coords.host == "poo" && coords.session != "" {
		go feed.PooActivity{Socket: socket, SessionID: coords.session, BrokerURL: brokerURL, RunID: runID, Token: token, Log: stderr}.Run(ctx)
	}
	hubCtx, cancelHub := context.WithCancel(ctx)
	defer cancelHub()
	var hubRecord *peeridentity.Record
	var hubDone chan int
	local := feed.Broker{
		RunID: runID, Token: token, BrokerURL: brokerURL,
		Limit: inv.Ints["limit"], RequestTimeout: inv.Durations["request-timeout"],
		LockDir: lockDir, AsksDir: inv.Flags["asks-dir"], Out: out, Log: stderr,
	}
	if topLevel {
		local.AfterLock = func(lockCtx context.Context) error {
			record, err := peeridentity.Register(lockCtx, topCfg, coords.host, coords.session, label)
			if err != nil {
				return err
			}
			if err := peeridentity.Write(coords.host, record); err != nil {
				peeridentity.Retire(lockCtx, record)
				return fmt.Errorf("write top-level peer record: %w", err)
			}
			hubRecord = &record
			hubDone = make(chan int, 1)
			if socket != "" {
				go feed.PooActivity{Socket: socket, SessionID: coords.session, BrokerURL: record.BrokerURL, RunID: record.RunID, Token: record.RunToken, Log: stderr}.Run(hubCtx)
			}
			go func() {
				hubDone <- feed.Broker{RunID: record.RunID, Token: record.RunToken, BrokerURL: record.BrokerURL, Limit: inv.Ints["limit"], RequestTimeout: inv.Durations["request-timeout"], LockDir: lockDir, Out: out, Log: stderr}.Run(hubCtx)
			}()
			return nil
		}
	}
	code := local.Run(ctx)
	if hubDone != nil {
		cancelHub()
		<-hubDone
	}
	if hubRecord != nil {
		retireCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		peeridentity.Retire(retireCtx, *hubRecord)
		cancel()
		_ = peeridentity.RemoveIfRun(coords.host, coords.session, hubRecord.RunID)
	}
	return exitCode(code), nil
}

// lockedWriter serializes NDJSON records from two feed consumers writing one
// session's push stream.
type lockedWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (w *lockedWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.w.Write(p)
}

// feedStatusSource adapts a control client to the status feed's source.
type feedStatusSource struct {
	client *client.Client
	events <-chan string
}

func (s *feedStatusSource) List(ctx context.Context) ([]map[string]any, error) {
	return s.client.ListContext(ctx)
}

func (s *feedStatusSource) Events() <-chan string { return s.events }

// handleFeedStatus streams the conversation's run set as view-feed data. It is
// a poo view feed: each line is {"data": {...}}, and the host keeps the latest
// value. The command only attaches; the inbox feed owns the supervisor. A status
// feed that starts first exits 1, and the host's restart backoff retries it
// until that supervisor is live.
func handleFeedStatus(ctx context.Context, inv clicontract.Invocation, stderr io.Writer) (any, error) {
	coords, err := controlCoordinatesFor(inv, "avenor feed status")
	if err != nil {
		return nil, err
	}
	socket := coords.socket
	c, err := client.Dial(socket)
	if err != nil {
		return nil, fmt.Errorf("avenor feed status: attach the supervisor at %s: %w", socket, err)
	}
	defer c.Close()
	if err := c.Subscribe(nil); err != nil {
		return nil, fmt.Errorf("avenor feed status: subscribe to the supervisor at %s: %w", socket, err)
	}
	ctx, stop := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	events := make(chan string, 64)
	supervisorEvents := c.Events()
	go func() {
		defer close(events)
		for {
			select {
			case <-ctx.Done():
				return
			case event, ok := <-supervisorEvents:
				if !ok {
					return
				}
				select {
				case events <- event.Event:
				case <-ctx.Done():
					return
				}
			}
		}
	}()

	signal.Ignore(syscall.SIGPIPE)
	runner := feed.Status{
		Source: &feedStatusSource{client: c, events: events},
		Out:    os.Stdout,
		Log:    stderr,
		// Only a conversation's own derived supervisor holds just that
		// conversation's runs; an explicit or shared socket stays totals-only.
		Children: coords.derived,
		Nested: func(ctx context.Context, runs []map[string]any) int {
			return feed.CountNested(ctx, runs, supervisor.SocketDir, feed.DialNestedSupervisor)
		},
	}
	return exitCode(runner.Run(ctx)), nil
}

// bindConversation binds the configured conversation on the supervisor the
// coordinates name. The bind is idempotent for a live conversation, so a feed
// restart rejoins the same inbox instead of starting a second identity. Only the
// conversation's own derived supervisor may be started for it, and only before
// this call: the bind itself never starts one.
func bindConversation(ctx context.Context, coords boundCoordinates) (messaging.MessageBindResult, error) {
	c, err := client.AttachOwner(coords.socket)
	if err != nil {
		return messaging.MessageBindResult{}, fmt.Errorf("attach %s: %w", coords.attachTarget(), err)
	}
	defer c.Close()
	return c.MessageBindContext(ctx, messaging.MessageBindRequest{Host: coords.host, SessionID: coords.session})
}
