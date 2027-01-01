package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"unicode/utf8"

	"github.com/sdougbrown/avenor/internal/appdir"
	"github.com/sdougbrown/avenor/internal/askclaim"
	"github.com/sdougbrown/avenor/internal/childmessaging"
	"github.com/sdougbrown/avenor/internal/childsurface"
	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/messaging/router"
	"github.com/sdougbrown/avenor/internal/peeridentity"
	"github.com/sdougbrown/avenor/internal/runtime"
	clicontract "github.com/sdougbrown/cli-contract"
)

// messageCommand declares the child-authenticated messaging command.
func messageCommand() *clicontract.Command {
	return &clicontract.Command{
		Name: "message", Short: "send messages as the current child run",
		Flags: append(messageAttachmentFlags(),
			clicontract.Flag{Name: "action", Kind: clicontract.String, Usage: "tell, ask, reply or withdraw", Required: true},
			clicontract.Flag{Name: "target", Kind: clicontract.String, Usage: "recipient run id or label"},
			clicontract.Flag{Name: "node", Kind: clicontract.String, Usage: "narrow the target by node name"},
			clicontract.Flag{Name: "message", Kind: clicontract.String, Usage: "message text"},
			clicontract.Flag{Name: "message-stdin", Kind: clicontract.Bool, Usage: "read the message text from stdin to EOF (mutually exclusive with --message)"},
			clicontract.Flag{Name: "reply-to", Kind: clicontract.String, Usage: "message id to reply to"},
			clicontract.Flag{Name: "message-id", Kind: clicontract.String, Usage: "message id to withdraw"},
			clicontract.Flag{Name: "return-if-busy", Kind: clicontract.Bool, Usage: "ask: return after one second for a running target if the inbox is active"},
			clicontract.Flag{Name: "timeout-ms", Kind: clicontract.Int, Usage: "wait in milliseconds (maximum 600000)"},
			clicontract.Flag{Name: "asks-dir", Kind: clicontract.String, Usage: "directory of feed ask records"},
		),
		InputRules: []*clicontract.Rule{
			clicontract.EnabledOn("message", clicontract.Not(clicontract.Truthy("message-stdin")), "--message and --message-stdin are mutually exclusive"),
		},
		Handle: handleMessage,
	}
}

// handleMessage routes one command through the shared child messaging router.
func handleMessage(ctx context.Context, inv clicontract.Invocation, _ io.Writer) (any, error) {
	if inv.Flags["action"] == "" {
		return nil, usageErrorf("avenor message: --action is required")
	}
	attachment, err := messageAttachment(ctx, inv, "avenor message")
	if err != nil {
		return nil, err
	}
	input := map[string]any{"action": inv.Flags["action"]}
	for _, field := range []struct{ flag, key string }{{"target", "target"}, {"node", "node"}, {"reply-to", "reply_to"}, {"message-id", "message_id"}} {
		if inv.Supplied[field.flag] {
			input[field.key] = inv.Flags[field.flag]
		}
	}
	if inv.Supplied["return-if-busy"] {
		input["return_if_busy"] = inv.Bools["return-if-busy"]
	}
	if inv.Supplied["timeout-ms"] {
		input["timeout_ms"] = inv.Ints["timeout-ms"]
	}
	stdinEnabled := inv.Supplied["message-stdin"] && inv.Bools["message-stdin"]
	switch {
	case stdinEnabled:
		text, err := readStdinText("message stdin", os.Stdin)
		if err != nil {
			return nil, fmt.Errorf("avenor message: %w", err)
		}
		if err := validateText("message stdin", text); err != nil {
			return nil, fmt.Errorf("avenor message: %w", err)
		}
		input["message"] = text
	case inv.Supplied["message"]:
		text := inv.Flags["message"]
		if err := validateText("--message", text); err != nil {
			return nil, fmt.Errorf("avenor message: %w", err)
		}
		input["message"] = text
	}
	raw, err := json.Marshal(input)
	if err != nil {
		return nil, err
	}
	// The command is the reply path of the broker feed, so it routes as the feed
	// surface. A top-level poo session has a hub peer record alongside its local
	// supervisor binding; choose the identity the action targets.
	opts, prepared, claimDir, useClaim, err := selectMessageIdentity(ctx, inv, attachment, inv.Flags["action"], inv.Flags["target"], inv.Flags["reply-to"], inv.Flags["asks-dir"])
	if err != nil {
		return nil, fmt.Errorf("avenor message: %w", err)
	}
	action := inv.Flags["action"]
	result, runErr := executeMessageRouter(ctx, opts, prepared, raw, claimDir, useClaim)
	if action == "withdraw" && attachment.Peer != nil && attachment.HasLocal {
		if runErr != nil || result.Outcome == messaging.OutcomeEdgeAbsent {
			localResult, localErr := executeMessageRouter(ctx, attachment.Local, nil, raw, "", false)
			if localErr == nil && localResult.Outcome != messaging.OutcomeEdgeAbsent {
				result, runErr = localResult, nil
			} else if runErr != nil {
				runErr = localErr
			}
		}
	}
	if runErr != nil {
		if object, _, ok := router.ToolFailure(runErr); ok {
			return failureResult(object), nil
		}
		return nil, fmt.Errorf("avenor message: %w", runErr)
	}
	return result.Output(), nil
}

func executeMessageRouter(ctx context.Context, opts childmessaging.Options, prepared *targetProvider, raw []byte, claimDir string, useClaim bool) (router.Result, error) {
	provider := prepared
	if provider == nil {
		p, err := newPreparedProvider(ctx, opts)
		if err != nil {
			return router.Result{}, err
		}
		provider = &targetProvider{MessageProvider: p}
	}
	defer provider.Close()
	var routed childsurface.Provider = provider
	if useClaim {
		routed = &askclaim.Provider{MessageProvider: provider.MessageProvider, Dir: claimDir}
	}
	rt, err := childsurface.Router(ctx, routed)
	if err != nil {
		return router.Result{}, err
	}
	return rt.Execute(ctx, raw)
}

func messageAttachmentFlags() []clicontract.Flag {
	return append(bindCoordinateFlags(),
		clicontract.Flag{Name: "broker-url", Kind: clicontract.String, Usage: "broker URL (default: $AVENOR_BROKER_URL)"},
		clicontract.Flag{Name: "run-id", Kind: clicontract.String, Usage: "caller run id (default: $AVENOR_RUN_ID)"},
		clicontract.Flag{Name: "token", Kind: clicontract.String, Usage: "broker token (default: $AVENOR_BROKER_TOKEN; prefer the environment)"},
	)
}

type messageIdentity struct {
	Local     childmessaging.Options
	HasLocal  bool
	Peer      *peeridentity.Record
	Coords    boundCoordinates
	Requested bool
}

// selectMessageIdentity picks the local supervisor or top-level hub peer that
// owns the requested action's target, falling back to the local binding when no
// hub peer record exists.
func selectMessageIdentity(ctx context.Context, inv clicontract.Invocation, identity messageIdentity, action, target, replyTo, asksDirFlag string) (childmessaging.Options, *targetProvider, string, bool, error) {
	if identity.Peer == nil {
		opts := identity.Local
		if action != "reply" {
			return opts, nil, "", false, nil
		}
		dir := asksDirFlag
		if dir == "" {
			var err error
			dir, err = askclaim.DefaultDir(appdir.StateHome(), opts.BrokerURL, opts.RunID)
			if err != nil {
				return childmessaging.Options{}, nil, "", false, err
			}
		}
		return opts, nil, dir, true, nil
	}
	hub := hubOptions(identity.Peer)
	if action == "reply" {
		if identity.HasLocal {
			localDir, err := localAskDir(asksDirFlag, identity.Local)
			if err == nil && askclaim.Pending(localDir, replyTo) {
				return identity.Local, nil, localDir, true, nil
			}
		}
		hubDir, err := askclaim.DefaultDir(appdir.StateHome(), hub.BrokerURL, hub.RunID)
		if err != nil {
			return childmessaging.Options{}, nil, "", false, err
		}
		return hub, nil, hubDir, true, nil
	}
	if action == "tell" || action == "ask" || action == "resume" {
		if target == messaging.ReservedParentAlias && identity.HasLocal {
			return identity.Local, nil, "", false, nil
		}
		opts, prepared := selectTargetProvider(ctx, identity, target, inv.Flags["node"])
		return opts, prepared, "", false, nil
	}
	return hub, nil, "", false, nil
}

// hubOptions returns the child-provider options for a top-level peer record.
func hubOptions(peer *peeridentity.Record) childmessaging.Options {
	return childmessaging.Options{
		BrokerURL: peer.BrokerURL,
		Token:     peer.RunToken,
		RunID:     peer.RunID,
	}
}

// targetProvider pins the selection so the router cannot resolve the same
// label again against a different roster between selection and delivery.
type targetProvider struct {
	*childmessaging.MessageProvider
	resolution *messaging.Resolution
	err        error
}

func (p *targetProvider) Resolve(ctx context.Context, ref, node string) (messaging.Resolution, error) {
	if p.err != nil {
		return messaging.Resolution{}, p.err
	}
	if p.resolution != nil {
		return *p.resolution, nil
	}
	return p.MessageProvider.Resolve(ctx, ref, node)
}

func selectTargetProvider(ctx context.Context, identity messageIdentity, target, node string) (childmessaging.Options, *targetProvider) {
	hub := hubOptions(identity.Peer)
	if target == "" || target == "self" || !identity.HasLocal || node == "" && (target == hub.RunID || target == messaging.OperatorRunID) {
		return hub, nil
	}
	if node == "" && target == identity.Local.RunID {
		return identity.Local, nil
	}
	type listing struct {
		provider  *childmessaging.MessageProvider
		records   []messaging.PeerRecord
		projected bool
		err       error
	}
	read := func(opts childmessaging.Options) listing {
		p, err := newPreparedProvider(ctx, opts)
		if err != nil {
			return listing{err: err}
		}
		peers, err := p.Peers(ctx, messaging.PeersRequest{Sender: messaging.Identity{RunID: opts.RunID}, Generation: p.Generation()})
		records, err := messaging.PeerRecords(peers, opts.RunID, err)
		return listing{p, records, peers.Conversations != nil, err}
	}
	local, remote := read(identity.Local), read(hub)
	choose := func(opts childmessaging.Options, chosen, other listing, res *messaging.Resolution, err error) (childmessaging.Options, *targetProvider) {
		if other.provider != nil {
			_ = other.provider.Close()
		}
		if chosen.provider == nil {
			return opts, nil
		}
		return opts, &targetProvider{MessageProvider: chosen.provider, resolution: res, err: err}
	}
	if !local.projected && !remote.projected {
		l, h := messaging.MatchPeerRecordsOnNode(local.records, target, false, node), messaging.MatchPeerRecordsOnNode(remote.records, target, false, node)
		if local.err == nil && l.Match == messaging.MatchUnique && (remote.err != nil || h.Match != messaging.MatchUnique) {
			return choose(identity.Local, local, remote, &l, nil)
		}
		return choose(hub, remote, local, &h, remote.err)
	}
	switch {
	case local.err != nil && remote.err == nil && remote.provider != nil:
		return choose(hub, remote, local, nil, nil)
	case remote.err != nil && local.err == nil && local.provider != nil:
		return choose(identity.Local, local, remote, nil, nil)
	case local.err != nil || remote.err != nil:
		if remote.provider != nil {
			err := remote.err
			if err == nil {
				err = local.err
			}
			return choose(hub, remote, local, nil, err)
		}
		err := local.err
		if err == nil {
			err = remote.err
		}
		return choose(identity.Local, local, remote, nil, err)
	}
	// Keep both versions for matching: a route id visible on only one broker
	// must resolve through that broker. Matching deduplicates by conversation.
	res := messaging.MatchPeerRecordsOnNode(append(remote.records, local.records...), target, false, node)
	if res.Match == messaging.MatchUnique {
		for _, row := range local.records {
			if row.Conversation != nil && row.Conversation == res.Conversation || row.Conversation == nil && res.Conversation == nil && row.RunID == res.RunID && !containsLegacyRun(remote.records, res.RunID) {
				return choose(identity.Local, local, remote, &res, nil)
			}
		}
	}
	return choose(hub, remote, local, &res, nil)
}

func containsLegacyRun(records []messaging.PeerRecord, runID string) bool {
	for _, row := range records {
		if row.Conversation == nil && row.RunID == runID {
			return true
		}
	}
	return false
}

func localAskDir(flag string, opts childmessaging.Options) (string, error) {
	if flag != "" {
		return flag, nil
	}
	return askclaim.DefaultDir(appdir.StateHome(), opts.BrokerURL, opts.RunID)
}

func messageAttachment(ctx context.Context, inv clicontract.Invocation, command string) (messageIdentity, error) {
	coords, requested, err := boundOptionalCoordinates(inv, command, "broker-url", "token", "run-id")
	if err != nil {
		return messageIdentity{}, err
	}
	identity := messageIdentity{Coords: coords, Requested: requested}
	if requested {
		c, bound, err := attachBoundRead(ctx, coords)
		if err != nil {
			return messageIdentity{}, fmt.Errorf("%s: %w", command, err)
		}
		defer c.Close()
		identity.Local = childmessaging.Options{BrokerURL: bound.BrokerURL, Token: bound.RunToken, RunID: bound.RunID}
		identity.HasLocal = true
		if coords.host != "" && coords.session != "" {
			if peer, ok := peeridentity.Read(coords.host, coords.session); ok {
				identity.Peer = &peer
			}
		}
		return identity, nil
	}
	identity.Local = childmessaging.Options{
		BrokerURL: orDefault(inv.Flags["broker-url"], os.Getenv(runtime.EnvBrokerURL)),
		Token:     orDefault(inv.Flags["token"], os.Getenv(runtime.EnvBrokerToken)),
		RunID:     orDefault(inv.Flags["run-id"], os.Getenv(runtime.EnvBrokerRunID)),
	}
	if identity.Local.BrokerURL == "" || identity.Local.Token == "" || identity.Local.RunID == "" {
		return messageIdentity{}, usageErrorf("%s: --broker-url, --token and --run-id (or their environment variables) are required", command)
	}
	identity.HasLocal = true
	return identity, nil
}

// messageStdinLimit bounds a --message-stdin read at 1 MiB of raw input for
// bounded memory; reading one byte past it detects oversized input without
// truncating it. The broker separately caps the entire JSON-encoded request
// at 1 MiB, so encoding and metadata can make the effective text limit
// smaller.
const messageStdinLimit = 1 << 20

// readStdinText reads a command's text input to EOF without truncating it. The
// bound is the message body's, which is the largest text a model-facing
// command takes.
func readStdinText(source string, r io.Reader) (string, error) {
	buf, err := io.ReadAll(io.LimitReader(r, messageStdinLimit+1))
	if err != nil {
		return "", err
	}
	if len(buf) > messageStdinLimit {
		return "", fmt.Errorf("%s exceeds 1 MiB", source)
	}
	return string(buf), nil
}

// validateText rejects invalid UTF-8 before the transport sees it. JSON
// encoding would otherwise replace those bytes with the Unicode replacement
// character.
func validateText(source, text string) error {
	if !utf8.ValidString(text) {
		return fmt.Errorf("%s is not valid UTF-8", source)
	}
	return nil
}
