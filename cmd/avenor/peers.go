package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/sdougbrown/avenor/internal/childmessaging"
	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/messaging/router"
	clicontract "github.com/sdougbrown/cli-contract"
)

var peersInputFlags = []clicontract.Flag{
	{Name: "action", Kind: clicontract.String, Usage: "list (default), rename, last, update or search"},
	{Name: "name", Kind: clicontract.String, Usage: "new display name"},
	{Name: "session-id", Kind: clicontract.String, Usage: "run to rename (must be the caller's own run)"},
	{Name: "target", Kind: clicontract.String, Usage: "peer run id or label whose last message to read"},
	{Name: "working-on", Kind: clicontract.String, Usage: "publish a working-on blurb; empty clears it"},
	{Name: "query", Kind: clicontract.String, Usage: "keyword to find in labels or working-on blurbs"},
	{Name: "repo", Kind: clicontract.String, Usage: "filter by working directory"},
	{Name: "harness", Kind: clicontract.String, Usage: "filter by harness"},
}

func peersCommand() *clicontract.Command {
	return &clicontract.Command{
		Name:   "peers",
		Short:  "discover and inspect peers as the current conversation or run",
		Flags:  append(messageAttachmentFlags(), peersInputFlags...),
		Handle: handlePeers,
	}
}

func handlePeers(ctx context.Context, inv clicontract.Invocation, _ io.Writer) (any, error) {
	identity, err := messageAttachment(ctx, inv, "avenor peers")
	if err != nil {
		return nil, err
	}
	fields := map[string]string{}
	for _, flag := range peersInputFlags {
		if inv.Supplied[flag.Name] {
			fields[strings.ReplaceAll(flag.Name, "-", "_")] = inv.Flags[flag.Name]
		}
	}
	input, err := json.Marshal(fields)
	if err != nil {
		return nil, err
	}
	if identity.Peer == nil {
		return executeLocalPeers(ctx, identity.Local, input)
	}
	hubOpts := childmessaging.Options{
		BrokerURL: identity.Peer.BrokerURL,
		Token:     identity.Peer.RunToken,
		RunID:     identity.Peer.RunID,
	}
	action := fields["action"]
	if action == "" {
		action = "list"
	}
	if action == "last" && fields["target"] != "" {
		opts, err := selectPeersIdentity(ctx, identity, fields["target"])
		if err != nil {
			return nil, err
		}
		return executeLocalPeers(ctx, opts, input)
	}
	if action == "rename" || action == "update" {
		var firstErr error
		var result map[string]any
		for _, opts := range []childmessaging.Options{identity.Local, hubOpts} {
			out, err := executePeersResult(ctx, opts, input)
			if err != nil && firstErr == nil {
				firstErr = err
				continue
			}
			result = out
		}
		if result == nil && firstErr != nil {
			return nil, firstErr
		}
		return result, nil
	}
	localProvider, err := newPreparedProvider(ctx, identity.Local)
	if err != nil {
		return nil, fmt.Errorf("avenor peers: %w", err)
	}
	defer localProvider.Close()
	hubProvider, err := newPreparedProvider(ctx, hubOpts)
	if err != nil {
		return nil, fmt.Errorf("avenor peers: %w", err)
	}
	defer hubProvider.Close()
	localResult, localErr := router.ExecutePeers(ctx, localProvider, input)
	if localErr != nil {
		return handlePeersFailure(localErr)
	}
	hubResult, hubErr := router.ExecutePeers(ctx, hubProvider, input)
	if hubErr != nil {
		return handlePeersFailure(hubErr)
	}
	localResult.Peers = append(localResult.Peers, hubResult.Peers...)
	if hubResult.MatchedOn != nil {
		if localResult.MatchedOn == nil {
			localResult.MatchedOn = map[string]string{}
		}
		for key, value := range hubResult.MatchedOn {
			localResult.MatchedOn[key] = value
		}
	}
	if hubResult.Outcome == messaging.OutcomeLost {
		localResult.Outcome = hubResult.Outcome
		localResult.Text = hubResult.Text
	}
	details := router.PeersDetails(localResult)
	if localResult.Outcome == messaging.OutcomeLost {
		details["outcome"] = localResult.Outcome
		details["message"] = localResult.Text
	}
	return details, nil
}

func selectPeersIdentity(ctx context.Context, identity messageIdentity, target string) (childmessaging.Options, error) {
	localMatches := false
	if identity.HasLocal {
		if p, err := newPreparedProvider(ctx, identity.Local); err == nil {
			if res, err := p.Resolve(ctx, target); err == nil && res.Match == messaging.MatchUnique {
				localMatches = true
			}
			_ = p.Close()
		}
	}
	hubMatches := false
	hub := childmessaging.Options{
		BrokerURL: identity.Peer.BrokerURL,
		Token:     identity.Peer.RunToken,
		RunID:     identity.Peer.RunID,
	}
	if p, err := newPreparedProvider(ctx, hub); err == nil {
		if res, err := p.Resolve(ctx, target); err == nil && res.Match == messaging.MatchUnique {
			hubMatches = true
		}
		_ = p.Close()
	}
	if localMatches && !hubMatches {
		return identity.Local, nil
	}
	return hub, nil
}

func newPreparedProvider(ctx context.Context, opts childmessaging.Options) (*childmessaging.MessageProvider, error) {
	p, err := childmessaging.NewMessageProvider(messaging.SurfaceFeed, opts)
	if err != nil {
		return nil, err
	}
	if err := p.Prepare(ctx); err != nil {
		_ = p.Close()
		return nil, err
	}
	return p, nil
}

func executeLocalPeers(ctx context.Context, opts childmessaging.Options, input json.RawMessage) (any, error) {
	provider, err := newPreparedProvider(ctx, opts)
	if err != nil {
		return nil, fmt.Errorf("avenor peers: %w", err)
	}
	defer provider.Close()
	result, err := router.ExecutePeers(ctx, provider, input)
	if err != nil {
		return handlePeersFailure(err)
	}
	details := router.PeersDetails(result)
	if result.Outcome == messaging.OutcomeLost {
		details["outcome"] = result.Outcome
		details["message"] = result.Text
	}
	return details, nil
}

func executePeersResult(ctx context.Context, opts childmessaging.Options, input json.RawMessage) (map[string]any, error) {
	provider, err := newPreparedProvider(ctx, opts)
	if err != nil {
		return nil, fmt.Errorf("avenor peers: %w", err)
	}
	defer provider.Close()
	result, err := router.ExecutePeers(ctx, provider, input)
	if err != nil {
		return nil, handlePeersError(err)
	}
	return router.PeersDetails(result), nil
}

func handlePeersFailure(err error) (any, error) {
	if object, _, ok := router.ToolFailure(err); ok {
		return failureResult(object), nil
	}
	return nil, fmt.Errorf("avenor peers: %w", err)
}

func handlePeersError(err error) error {
	if _, _, ok := router.ToolFailure(err); ok {
		return err
	}
	return fmt.Errorf("avenor peers: %w", err)
}
