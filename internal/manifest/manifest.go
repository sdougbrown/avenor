package manifest

import (
	"bytes"
	"embed"
	"encoding/json"
	"fmt"
	"strings"
	"text/template"
	"time"

	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/runtime"
)

//go:embed templates/*.tmpl
var templates embed.FS

// Spec is everything one manifest pair is rendered from. The commands are
// complete argv including the executable, and each env map is the environment
// the runtime attaches to the entries it belongs to.
type Spec struct {
	FeedCommand    []string
	FeedEnv        map[string]string
	MessageCommand []string
	MessageEnv     map[string]string
	PeersCommand   []string
	GroupCommand   []string

	// Delegation includes the spawn, status, await, result, prompt, cancel and answer
	// entries. DelegationEnv is their shared environment; a run-scoped child
	// leaves it empty because its supervisor coordinates ride in argv.
	Delegation    bool
	DelegationEnv map[string]string
	SpawnCommand  []string
	Placements    []runtime.Placement
	StatusCommand []string
	AwaitCommand  []string
	ResultCommand []string
	PromptCommand []string
	CancelCommand []string
	AnswerCommand []string
}

// MessageTimeout is the budget the message entry declares, a margin over the
// router's own wait.
func MessageTimeout() time.Duration { return messaging.MaxWait + 30*time.Second }

// Render returns the feed manifest and the CLI-registry manifest for spec.
func Render(spec Spec) (feed, registry []byte, err error) {
	if feed, err = RenderFeed(spec); err != nil {
		return nil, nil, err
	}
	if registry, err = RenderRegistry(spec); err != nil {
		return nil, nil, err
	}
	return feed, registry, nil
}

// RenderFeed returns just the feed manifest.
func RenderFeed(spec Spec) ([]byte, error) {
	if len(spec.FeedCommand) == 0 {
		return nil, fmt.Errorf("feed command is required")
	}
	return execute(spec, "feed.json.tmpl")
}

// RenderRegistry returns just the CLI-registry manifest.
func RenderRegistry(spec Spec) ([]byte, error) {
	if len(spec.MessageCommand) == 0 {
		return nil, fmt.Errorf("message command is required")
	}
	if len(spec.GroupCommand) == 0 {
		return nil, fmt.Errorf("group command is required")
	}
	if len(spec.PeersCommand) == 0 {
		return nil, fmt.Errorf("peers command is required")
	}
	if spec.Delegation {
		for name, command := range map[string][]string{
			"spawn":  spec.SpawnCommand,
			"status": spec.StatusCommand,
			"await":  spec.AwaitCommand,
			"result": spec.ResultCommand,
			"prompt": spec.PromptCommand,
			"cancel": spec.CancelCommand,
			"answer": spec.AnswerCommand,
		} {
			if len(command) == 0 {
				return nil, fmt.Errorf("delegation manifest requires the %s command", name)
			}
		}
	}
	return execute(spec, "registry.json.tmpl")
}

// execute parses the embedded templates and renders one of them.
func execute(spec Spec, name string) ([]byte, error) {
	data := struct {
		Spec
		Timeout         string
		MessageSchema   map[string]any
		PeersSchema     map[string]any
		GroupSchema     map[string]any
		PlacementSchema map[string]any
	}{Spec: spec, Timeout: MessageTimeout().String()}
	if name == "registry.json.tmpl" {
		// resume is owner-only, and control_reply has no supported surface.
		data.MessageSchema = messaging.MessageInputFlatSchemaFor("tell", "ask", "reply", "withdraw")
		data.PeersSchema = messaging.PeersInputFlatSchema()
		data.GroupSchema = messaging.GroupInputFlatSchema()
		for _, schema := range []map[string]any{data.MessageSchema, data.PeersSchema, data.GroupSchema} {
			for _, key := range []string{"$schema", "$id", "title", "description"} {
				delete(schema, key)
			}
		}
		groupProperties := data.GroupSchema["properties"].(map[string]any)
		delete(groupProperties["action"].(map[string]any), "default")
		delete(groupProperties["omit_posts"].(map[string]any), "default")
		for key, description := range map[string]string{
			"group":            "Group name",
			"after_seq":        "Read posts after this sequence number",
			"before_seq":       "Read posts before this sequence number (0 means unbounded)",
			"from":             "Match author label (case-insensitive), run ID or conversation ID (256 bytes max)",
			"query":            "Search post bodies for a case-insensitive substring (256 bytes max)",
			"tail":             "Read the latest matches in chronological order",
			"omit_posts":       "Omit posts and return only the group summary and live roster",
			"cursor":           "Continue a previous list page",
			"expected_version": "Current summary version required for update",
			"include_closed":   "Include closed groups in list",
			"limit":            "List or read page size (1–100)",
			"message":          "Post body",
			"node":             "Node for notification targets",
			"notify":           "Peers to notify",
			"notify_members":   "Notify group members",
			"reason":           "Reason for closing",
			"role":             "Role when joining",
			"summary":          "Initial or replacement pinned summary",
			"scope":            "hub, local or all (list only)",
		} {
			groupProperties[key].(map[string]any)["description"] = description
		}
		messageProperties := data.MessageSchema["properties"].(map[string]any)
		messageProperties["action"].(map[string]any)["description"] = "Action to perform: tell — Deliver a message without creating a reply edge; ask — Deliver a message and wait for one reply; reply — Answer an inbound message; withdraw — Retract an ask this caller sent."
		messageProperties["target"].(map[string]any)["description"] = "Recipient: self, parent (immediate spawn parent, without node), operator (the human running these agents; tell or ask, without node), a broker/runtime id, a host-surface public run id, or a peer label."
		messageProperties["message"].(map[string]any)["description"] = "Text the recipient reads, question the recipient answers, or reply text the asker reads."
		properties := data.PeersSchema["properties"].(map[string]any)
		delete(properties["action"].(map[string]any), "default")
		if spec.Delegation && len(spec.Placements) > 0 {
			ids := make([]string, 0, len(spec.Placements))
			var description strings.Builder
			description.WriteString("Placement configured on the supervisor handling this spawn. Omit to use that supervisor's normal launch behavior.")
			for _, placement := range spec.Placements {
				ids = append(ids, placement.ID)
				fmt.Fprintf(&description, "\n- %s: %s", placement.ID, placement.Description)
			}
			data.PlacementSchema = map[string]any{
				"type": "string", "enum": ids, "description": description.String(),
			}
		}
	}
	jsonValue := func(value any) string { b, _ := json.Marshal(value); return string(b) }
	t, err := template.New("manifests").Funcs(template.FuncMap{"json": jsonValue}).ParseFS(templates, "templates/*.tmpl")
	if err != nil {
		return nil, err
	}
	var buffer bytes.Buffer
	if err := t.ExecuteTemplate(&buffer, name, data); err != nil {
		return nil, err
	}
	return buffer.Bytes(), nil
}
