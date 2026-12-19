package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/sdougbrown/avenor/internal/childmessaging"
	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/messaging/parentlink"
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
	{Name: "node", Kind: clicontract.String, Usage: "filter peers or narrow the target by node name"},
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
		return executeLocalPeers(ctx, identity.Local, nil, input)
	}
	hubOpts := hubOptions(identity.Peer)
	action := fields["action"]
	if action == "" {
		action = "list"
	}
	if action == "last" && fields["target"] != "" {
		opts, prepared := selectTargetProvider(ctx, identity, fields["target"], fields["node"])
		return executeLocalPeers(ctx, opts, prepared, input)
	}
	if action == "rename" {
		opts := hubOpts
		if fields["session_id"] == identity.Local.RunID {
			opts = identity.Local
		}
		return executeLocalPeers(ctx, opts, nil, input)
	}
	if action == "update" {
		var firstErr error
		var result map[string]any
		for _, opts := range []childmessaging.Options{identity.Local, hubOpts} {
			out, err := executePeersResult(ctx, opts, input)
			if err != nil {
				if firstErr == nil {
					firstErr = err
				}
				continue
			}
			result = out
		}
		if firstErr != nil {
			return nil, fmt.Errorf("avenor peers: one identity failed: %w", firstErr)
		}
		return result, nil
	}
	localResult, localErr := executePeersRaw(ctx, identity.Local, input)
	hubResult, hubErr := executePeersRaw(ctx, hubOpts, input)
	if localErr != nil && hubErr != nil {
		return handlePeersFailure(localErr)
	}
	if localErr != nil {
		localResult = hubResult
		hubResult = router.Result{}
	}
	branchID := parentlink.LocalBranchID(identity.Coords.socket)
	localResult.Peers = mergePeerRecords(localResult.Peers, hubResult.Peers, branchID)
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

func mergePeerRecords(local, hub []messaging.PeerRecord, branchID string) []messaging.PeerRecord {
	seen := make(map[string]struct{}, len(local)+len(hub))
	conversations := make(map[string]int, len(local)+len(hub))
	merged := make([]messaging.PeerRecord, 0, len(local)+len(hub))
	for i, rows := range [][]messaging.PeerRecord{local, hub} {
		for _, row := range rows {
			if row.Conversation != nil {
				if index, ok := conversations[row.ConversationID]; ok {
					merged[index].Self = merged[index].Self || row.Self
					continue
				}
				conversations[row.ConversationID] = len(merged)
				merged = append(merged, row)
				continue
			}
			if row.RunID != "" {
				if _, ok := seen[row.RunID]; ok {
					continue
				}
				seen[row.RunID] = struct{}{}
				if i == 0 && branchID != "" {
					seen[parentlink.ParentRunKey(branchID, row.RunID)] = struct{}{}
				}
			}
			merged = append(merged, row)
		}
	}
	return merged
}

func executePeersRaw(ctx context.Context, opts childmessaging.Options, input json.RawMessage) (router.Result, error) {
	provider, err := newPreparedProvider(ctx, opts)
	if err != nil {
		return router.Result{}, fmt.Errorf("avenor peers: %w", err)
	}
	defer provider.Close()
	return router.ExecutePeers(ctx, provider, input)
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

func executeLocalPeers(ctx context.Context, opts childmessaging.Options, prepared *targetProvider, input json.RawMessage) (any, error) {
	provider := prepared
	if provider == nil {
		p, err := newPreparedProvider(ctx, opts)
		if err != nil {
			return nil, fmt.Errorf("avenor peers: %w", err)
		}
		provider = &targetProvider{MessageProvider: p}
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
