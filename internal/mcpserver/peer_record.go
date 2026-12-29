package mcpserver

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/sdougbrown/avenor/internal/askclaim"
	"github.com/sdougbrown/avenor/internal/childmessaging"
	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/messaging/router"
	"github.com/sdougbrown/avenor/internal/peeridentity"
)

// codexPeerFileArg is the hook-owned input property that binds one message or
// peers call to the Codex session which made it. Codex's plugin MCP server is
// shared by every conversation in the host process, so the tool call itself
// carries the session record; the hook sets this property after the model's
// arguments and the model never needs to know it exists. It names a file, never
// a credential: the record under it is mode 0600 and the broker token stays
// inside this process. claudePeerFileArg does the same for a Claude Code
// session, whose plugin hook writes the record.
const (
	codexPeerFileArg  = "codex_peer_file"
	claudePeerFileArg = "claude_peer_file"
	agyPeerFileArg    = "agy_peer_file"
)

// peerBinding is the session record one call names: the host that wrote it
// and the file. The zero value is an unbound call, served as the supervisor.
type peerBinding struct {
	host string
	file string
}

// peerHosts lists each host that binds a call, keyed by the directory
// its records live under and the property that names them.
var peerHosts = []struct {
	host  string
	arg   string
	title string
	// message reports whether the message tool honors this host's binding.
	// The Claude plugin serves its own tell, ask and reply and binds only the
	// peers tool.
	message bool
}{
	{"codex", codexPeerFileArg, "Codex", true},
	{"claude", claudePeerFileArg, "Claude", false},
	{"agy", agyPeerFileArg, "Antigravity", true},
}

// hostPeer is one validated record plus the directory its poller owns.
type hostPeer struct {
	record peeridentity.Record
	dir    string
}

// readCodexPeerRecord validates the shape before trusting a byte of it: a
// regular owner-only file at <root>/peers/<host>/<session>/identity.json whose
// record names the same session. Containment is structural rather than rooted
// at a resolved AVENOR_HOME because the host spawns its MCP server with a
// narrow environment that need not carry the variable the hook saw.
func readCodexPeerRecord(file string) (*hostPeer, error) {
	return readPeerRecord(file, "codex")
}

// readPeerRecord reads one host's record under the same checks for every host.
func readPeerRecord(file, host string) (*hostPeer, error) {
	record, dir, err := peeridentity.ReadFile(filepath.Clean(file), host)
	if err != nil {
		return nil, err
	}
	return &hostPeer{record: record, dir: dir}, nil
}

// brokerMessageProvider builds the shared broker-authenticated provider over one
// surface's own run credentials, so tell, ask, reply, withdraw, peers and last
// all speak as that run rather than as the supervisor. A reply claims the ask
// record the surface's inbox feed wrote under asksDir.
func brokerMessageProvider(ctx context.Context, runID, token, brokerURL, asksDir string) (*askclaim.Provider, error) {
	shared, err := childmessaging.NewMessageProvider(messaging.SurfaceMCP, childmessaging.Options{
		RunID:     runID,
		Token:     token,
		BrokerURL: brokerURL,
	})
	if err != nil {
		return nil, err
	}
	if err := shared.Prepare(ctx); err != nil {
		_ = shared.Close()
		return nil, err
	}
	return &askclaim.Provider{MessageProvider: shared, Dir: asksDir}, nil
}

// provider builds the shared broker-authenticated provider over this peer's own
// credentials. A reply claims the ask record the poller wrote under the peer's
// asks directory.
func (p *hostPeer) provider(ctx context.Context) (*askclaim.Provider, error) {
	return brokerMessageProvider(ctx, p.record.RunID, p.record.RunToken, p.record.BrokerURL, filepath.Join(p.dir, "asks"))
}

// splitPeerFile removes the hook's binding from the router's input. The
// router validates a closed property set, so the binding never reaches it; a
// malformed envelope is left alone for the router to report in its own words.
// A call naming two bindings is refused: it would have no single identity.
func splitPeerFile(raw json.RawMessage) (json.RawMessage, peerBinding, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return raw, peerBinding{}, nil
	}
	var binding peerBinding
	for _, h := range peerHosts {
		value, ok := fields[h.arg]
		if !ok {
			continue
		}
		delete(fields, h.arg)
		var file string
		if err := json.Unmarshal(value, &file); err != nil {
			return nil, peerBinding{}, fmt.Errorf("%s must be a string", h.arg)
		}
		if binding.host != "" {
			return nil, peerBinding{}, fmt.Errorf("a call may carry only one peer binding")
		}
		binding = peerBinding{host: h.host, file: file}
	}
	if binding.host == "" {
		return raw, peerBinding{}, nil
	}
	cleaned, err := json.Marshal(fields)
	if err != nil {
		return nil, peerBinding{}, err
	}
	return cleaned, binding, nil
}

// messageSurface is the provider one merged-tool call routes through, plus the
// supervisor binding the owner surface records for a later withdraw.
type messageSurface struct {
	provider       router.Provider
	supervisorPath string
	cleanup        func()
}

func (m messageSurface) close() {
	if m.cleanup != nil {
		m.cleanup()
	}
}

// sanitizeCredential keeps one credential out of a refusal's text. A broker
// failure can quote the request it rejected, so the credential is replaced
// wherever it appears rather than trusted to be absent.
func sanitizeCredential(message, credential string) string {
	if credential == "" {
		return message
	}
	return strings.ReplaceAll(message, credential, "[redacted]")
}

// messageSurfaceFor chooses the caller's identity. A bound Codex or Claude
// call speaks as its own run; resume keeps the owner path because a
// broker-authenticated run may only continue a run it spawned.
//
// A launch-declared conversation speaks as the run it bound, which is the same
// run the host's inbox feed claims asks under: the two readings of "the
// conversation's own ask" meet in one ask directory, so a reply works whether
// the ask arrived through the MCP inbox or through `avenor feed broker`. A
// declaration the launch never bound has no credentials to speak with, so it
// is refused rather than answered as the supervisor.
func (s *Server) messageSurfaceFor(ctx context.Context, raw json.RawMessage, binding peerBinding, peerAllowed bool) (messageSurface, error) {
	if surface, handled, err := s.overrideMessageSurface(ctx, raw, binding, peerAllowed); handled || err != nil {
		return surface, err
	}
	return s.coreForCall().defaultMessageSurface(ctx, raw, s.callContext())
}

// overrideMessageSurface handles the MCP-only identity sources. The bool
// reports whether it answered; false lets Core build its default supervisor
// provider.
func (s *Server) overrideMessageSurface(ctx context.Context, raw json.RawMessage, binding peerBinding, peerAllowed bool) (messageSurface, bool, error) {
	if peerAllowed && binding.file != "" {
		refused := func(err error, credential string) error {
			return &router.ToolError{
				Code:    "refused",
				Message: "the avenor " + peerHostTitle(binding.host) + " peer record cannot be used: " + sanitizeCredential(err.Error(), credential),
				Facts:   map[string]string{},
			}
		}
		peer, err := readPeerRecord(binding.file, binding.host)
		if err != nil {
			return messageSurface{}, true, refused(err, "")
		}
		provider, err := peer.provider(ctx)
		if err != nil {
			return messageSurface{}, true, refused(err, peer.record.RunToken)
		}
		return messageSurface{provider: provider, cleanup: func() { _ = provider.Close() }}, true, nil
	}
	if peerAllowed && s.hostBind != nil {
		supervisorPath := s.coreForCall().messageSupervisorPath(raw)
		bound, ok := s.hostBind.boundState()
		if !ok {
			return messageSurface{}, true, &router.ToolError{
				Code:    "refused",
				Message: "the bound host conversation has no active broker identity",
				Facts:   map[string]string{},
			}
		}
		if supervisorPath == "" || supervisorPath == bound.supervisorPath {
			provider, err := brokerMessageProvider(ctx, bound.result.RunID, bound.result.RunToken, bound.result.BrokerURL, bound.asksDir)
			if err != nil {
				return messageSurface{}, true, &router.ToolError{
					Code:    "refused",
					Message: "the bound host conversation cannot reach its broker: " + sanitizeCredential(err.Error(), bound.result.RunToken),
					Facts:   map[string]string{},
				}
			}
			return messageSurface{provider: provider, supervisorPath: bound.supervisorPath, cleanup: func() { _ = provider.Close() }}, true, nil
		}
	}
	return messageSurface{}, false, nil
}

func peerHostTitle(host string) string {
	for _, h := range peerHosts {
		if h.host == host {
			return h.title
		}
	}
	return host
}

// messageAction reads the action the router will route. An absent action is the
// peers default and never reaches here for the message tool.
func messageAction(raw json.RawMessage) string {
	var fields struct {
		Action string `json:"action"`
	}
	_ = json.Unmarshal(raw, &fields)
	return strings.TrimSpace(fields.Action)
}
