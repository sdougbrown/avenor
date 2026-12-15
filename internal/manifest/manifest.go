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

	// Delegation includes the spawn, status, await, result, cancel and answer
	// entries. DelegationEnv is their shared environment; a run-scoped child
	// leaves it empty because its supervisor coordinates ride in argv.
	Delegation    bool
	DelegationEnv map[string]string
	SpawnCommand  []string
	Placements    []runtime.Placement
	StatusCommand []string
	AwaitCommand  []string
	ResultCommand []string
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
	if len(spec.PeersCommand) == 0 {
		return nil, fmt.Errorf("peers command is required")
	}
	if spec.Delegation {
		for name, command := range map[string][]string{
			"spawn":  spec.SpawnCommand,
			"status": spec.StatusCommand,
			"await":  spec.AwaitCommand,
			"result": spec.ResultCommand,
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
		PlacementSchema map[string]any
	}{Spec: spec, Timeout: MessageTimeout().String()}
	if name == "registry.json.tmpl" {
		data.MessageSchema = messaging.MessageInputFlatSchema()
		data.PeersSchema = messaging.PeersInputFlatSchema()
		for _, schema := range []map[string]any{data.MessageSchema, data.PeersSchema} {
			for _, key := range []string{"$schema", "$id", "title", "description"} {
				delete(schema, key)
			}
		}
		messageProperties := data.MessageSchema["properties"].(map[string]any)
		for _, key := range []string{"idempotency_key", "label", "payload"} {
			delete(messageProperties, key)
		}
		action := messageProperties["action"].(map[string]any)
		action["enum"] = []string{"tell", "ask", "reply", "withdraw"}
		action["description"] = "Action to perform: tell — Deliver a message without creating a reply edge; ask — Deliver a message and wait for one reply; reply — Answer an inbound message; withdraw — Retract an ask this caller sent."
		messageProperties["target"].(map[string]any)["description"] = "Recipient: a reserved self alias, a broker/runtime id, a host-surface public run id, or a peer label."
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
