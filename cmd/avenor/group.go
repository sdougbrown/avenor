package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
	"unicode/utf8"

	"github.com/sdougbrown/avenor/internal/messaging/router"
	clicontract "github.com/sdougbrown/cli-contract"
)

var groupInputFlags = []clicontract.Flag{
	{Name: "action", Kind: clicontract.String, Usage: "list (default), join, leave, post, read, update or close"},
	{Name: "after-seq", Kind: clicontract.Int, Usage: "Read posts after this sequence number"},
	{Name: "before-seq", Kind: clicontract.Int, Usage: "Read posts before this sequence number (0 means unbounded)"},
	{Name: "from", Kind: clicontract.String, Usage: "Match author label (case-insensitive), run ID or conversation ID (256 bytes max)"},
	{Name: "query", Kind: clicontract.String, Usage: "Search post bodies for a case-insensitive substring (256 bytes max)"},
	{Name: "tail", Kind: clicontract.Bool, Usage: "Read the latest matches in chronological order"},
	{Name: "omit-posts", Kind: clicontract.Bool, Usage: "Omit posts and return only the group summary and live roster"},
	{Name: "cursor", Kind: clicontract.String, Usage: "Continue a previous list page"},
	{Name: "expected-version", Kind: clicontract.Int, Usage: "Current summary version required for update"},
	{Name: "group", Kind: clicontract.String, Usage: "Group name"},
	{Name: "include-closed", Kind: clicontract.Bool, Usage: "Include closed groups in list"},
	{Name: "limit", Kind: clicontract.Int, Usage: "List or read page size (1–100)"},
	{Name: "message", Kind: clicontract.String, Usage: "Post body"},
	{Name: "node", Kind: clicontract.String, Usage: "Node for notification targets"},
	{Name: "notify", Kind: clicontract.Repeat, Usage: "peer to notify (repeatable)"},
	{Name: "notify-members", Kind: clicontract.Bool, Usage: "Notify group members"},
	{Name: "reason", Kind: clicontract.String, Usage: "Reason for closing"},
	{Name: "role", Kind: clicontract.String, Usage: "Role when joining"},
	{Name: "scope", Kind: clicontract.String, Usage: "hub, local or all (list only)"},
	{Name: "summary", Kind: clicontract.String, Usage: "Initial or replacement pinned summary"},
}

func groupCommand() *clicontract.Command {
	flags := append(messageAttachmentFlags(), groupInputFlags...)
	return &clicontract.Command{
		Name:  "group",
		Short: "participate in peer groups",
		Flags: append(flags,
			clicontract.Flag{Name: "stdin", Kind: clicontract.Bool, Usage: "read post message or join/update summary from stdin"},
			clicontract.Flag{Name: "body-file", Kind: clicontract.String, Usage: "read post message or join/update summary from a UTF-8 file"},
			clicontract.Flag{Name: "message-stdin", Kind: clicontract.Bool, Usage: "read post from stdin"},
			clicontract.Flag{Name: "summary-stdin", Kind: clicontract.Bool, Usage: "read summary from stdin"},
		),
		Handle: handleGroup,
	}
}

func handleGroup(ctx context.Context, inv clicontract.Invocation, _ io.Writer) (any, error) {
	fields := map[string]any{}
	for _, flag := range groupInputFlags {
		name := flag.Name
		if !inv.Supplied[name] {
			continue
		}
		key := strings.ReplaceAll(name, "-", "_")
		switch flag.Kind {
		case clicontract.Int:
			fields[key] = inv.Ints[name]
		case clicontract.Bool:
			fields[key] = inv.Bools[name]
		case clicontract.Repeat:
			fields[key] = inv.Repeated[name]
		default:
			fields[key] = inv.Flags[name]
		}
	}
	var source string
	for _, flag := range []string{"message", "summary", "message-stdin", "summary-stdin", "stdin", "body-file"} {
		if !inv.Supplied[flag] {
			continue
		}
		if source != "" {
			return nil, fmt.Errorf("--%s and --%s are mutually exclusive", source, flag)
		}
		source = flag
	}
	if source == "stdin" || source == "body-file" || inv.Bools["message-stdin"] || inv.Bools["summary-stdin"] {
		var name string
		switch fields["action"] {
		case "post":
			name = "message"
		case "join", "update":
			name = "summary"
		default:
			return nil, fmt.Errorf("--%s requires post, join or update", source)
		}
		if strings.HasSuffix(source, "-stdin") && source != name+"-stdin" {
			return nil, fmt.Errorf("use --%s-stdin for %s", name, fields["action"])
		}
		in := os.Stdin
		if source == "body-file" {
			file, err := os.Open(inv.Flags[source])
			if err != nil {
				return nil, err
			}
			defer file.Close()
			in = file
		}
		body, err := readStdinText(source, in)
		if err != nil {
			return nil, err
		}
		if !utf8.ValidString(body) {
			return nil, fmt.Errorf("--%s requires UTF-8 text", source)
		}
		fields[name] = body
	}
	input, err := json.Marshal(fields)
	if err != nil {
		return nil, err
	}
	identity, err := messageAttachment(ctx, inv, "avenor group")
	if err != nil {
		return nil, err
	}
	opts := identity.Local
	if identity.Peer != nil && fields["scope"] != "local" && fields["scope"] != "all" {
		opts = hubOptions(identity.Peer)
	}
	provider, err := newPreparedProvider(ctx, opts)
	if err != nil {
		return nil, fmt.Errorf("avenor group: %w", err)
	}
	defer provider.Close()
	result, err := router.ExecuteGroup(ctx, provider, input)
	if err != nil {
		if object, _, ok := router.ToolFailure(err); ok {
			return failureResult(object), nil
		}
		return nil, fmt.Errorf("avenor group: %w", err)
	}
	return router.GroupDetails(result), nil
}
