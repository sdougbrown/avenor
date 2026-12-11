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
	attachment, err := messageAttachment(ctx, inv, "avenor peers")
	if err != nil {
		return nil, err
	}
	provider, err := childmessaging.NewMessageProvider(messaging.SurfaceFeed, attachment)
	if err != nil {
		return nil, fmt.Errorf("avenor peers: %w", err)
	}
	defer provider.Close()
	if err := provider.Prepare(ctx); err != nil {
		return nil, fmt.Errorf("avenor peers: %w", err)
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
	result, err := router.ExecutePeers(ctx, provider, input)
	if err != nil {
		if object, _, ok := router.ToolFailure(err); ok {
			return failureResult(object), nil
		}
		return nil, fmt.Errorf("avenor peers: %w", err)
	}
	details := router.PeersDetails(result)
	if result.Outcome == messaging.OutcomeLost {
		details["outcome"] = result.Outcome
		details["message"] = result.Text
	}
	return details, nil
}
