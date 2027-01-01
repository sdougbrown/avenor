// Package bridge serves host tools over newline-delimited JSON-RPC on stdio.
package bridge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"github.com/sdougbrown/avenor/internal/brokeradmin"
	"github.com/sdougbrown/avenor/internal/mcpserver"
	"github.com/sdougbrown/avenor/internal/messaging"
)

const protocolVersion = 1

var surfaces = map[string]struct{ host, child messaging.Surface }{
	"pi":       {messaging.SurfacePiHost, messaging.SurfacePiChild},
	"opencode": {messaging.SurfaceOpenCode, messaging.SurfaceOpenCode},
	"dsh":      {messaging.SurfaceDSHHost, messaging.SurfaceDSHChild},
}

func ValidHost(host string) bool { _, ok := surfaces[host]; return ok }

type request struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

// Keys retain the distinction between 1 and "1" but not alternate escapes
// of the same string. Integer IDs never round-trip through float64.
func key(id json.RawMessage) string {
	if len(id) == 0 {
		return ""
	}
	if id[0] == '"' {
		var s string
		if json.Unmarshal(id, &s) == nil {
			return "s" + s
		}
	} else if (id[0] == '-' || id[0] >= '0' && id[0] <= '9') && !bytes.ContainsAny(id, ".eE") {
		if string(id) == "-0" {
			return "0"
		}
		return string(id)
	}
	return ""
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

type response struct {
	watch   *watch
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

func (r request) reply(result any) response {
	return response{JSONRPC: "2.0", ID: r.ID, Result: result}
}
func (r request) reject(code int, msg string) response {
	return response{JSONRPC: "2.0", ID: r.ID, Error: &rpcError{Code: code, Message: msg}}
}

type session struct {
	central       *brokeradmin.ClientConfig
	repos         sync.Map
	output        context.Context
	watches       watchRegistry
	ctx           context.Context
	notifications chan notification
	conversations sync.Map // session id -> *conversation
	host          string
	mode          string
	child         *messaging.MessageBindResult
	opts          mcpserver.CoreOptions
	core          *mcpserver.Core
	call          mcpserver.CallContext
}

func (s *session) init(r request) response {
	if s.core != nil {
		return r.reject(-32600, "bridge already initialized")
	}
	var p struct {
		piOptions
		Version    json.RawMessage `json:"protocol_version"`
		Host       string          `json:"host"`
		Socket     string          `json:"supervisor_socket"`
		DefaultDir string          `json:"default_dir"`
		Central    json.RawMessage `json:"central"`
	}
	if json.Unmarshal(r.Params, &p) != nil {
		return r.reject(-32602, "invalid init parameters")
	}
	var version int
	if json.Unmarshal(p.Version, &version) != nil || version != protocolVersion {
		res := r.reject(-32001, "unsupported protocol_version")
		res.Error.Data = map[string]any{"supported": protocolVersion, "received": p.Version}
		return res
	}
	if !ValidHost(p.Host) {
		return r.reject(-32602, "host must be pi, opencode or dsh")
	}
	if s.host != "" && s.host != p.Host {
		return r.reject(-32602, "host conflicts with --host")
	}
	opts := s.opts
	if p.Socket != "" {
		if opts.SupervisorSocket != "" && opts.SupervisorSocket != p.Socket {
			return r.reject(-32602, "supervisor_socket conflicts with --supervisor-socket")
		}
		opts.SupervisorSocket = p.Socket
	}
	core, err := mcpserver.NewCore(opts)
	if err != nil {
		return r.reject(-32602, err.Error())
	}
	candidate := session{host: p.Host}
	if err := candidate.configure(p.piOptions, p.Central); err != nil {
		_ = core.Close()
		return r.reject(-32602, err.Error())
	}
	s.host, s.mode, s.central, s.child = p.Host, candidate.mode, candidate.central, candidate.child
	s.core = core
	s.call = mcpserver.CallContext{Surface: surfaces[p.Host].host, SpawnExtra: mcpserver.SpawnExtra{DefaultDir: p.DefaultDir}}
	return r.reply(map[string]any{"protocol_version": protocolVersion, "mode": s.mode, "host": p.Host})
}

func (s *session) tool(ctx context.Context, r request) response {
	var p struct {
		SessionID string          `json:"session_id"`
		Tool      string          `json:"tool"`
		Args      json.RawMessage `json:"args"`
	}
	if json.Unmarshal(r.Params, &p) != nil || p.Tool == "" || (len(p.Args) > 0 && p.Args[0] != '{') {
		return r.reject(-32602, "expected tool name and optional args object")
	}
	call := s.call
	var b *generation
	if p.SessionID != "" {
		b = s.bound(p.SessionID)
		if b == nil {
			return r.reject(-32602, "session "+p.SessionID+" is not bound")
		}
	}
	messagingTool := p.Tool == "message" || p.Tool == "peers" || p.Tool == "group"
	if b != nil && s.host == "pi" {
		var cancel context.CancelFunc
		ctx, cancel = context.WithCancel(ctx)
		defer cancel()
		stop := context.AfterFunc(b.ctx, cancel)
		defer stop()
	}
	if s.child != nil && (b == nil || !messagingTool) {
		return r.reject(-32602, "child mode requires a bound messaging tool")
	}
	if s.host == "pi" && s.central != nil && messagingTool && b == nil {
		return r.reject(-32602, "central messaging requires a bound session")
	}
	if b != nil && s.host == "pi" && b.central != nil && b.owner.Load() == nil && p.Tool == "spawn" {
		if err := b.attachOwner(ctx); err != nil {
			return r.reject(-32603, err.Error())
		}
	}
	var parentWarning, shutdownPath string
	// Only DSH supports host messaging without a session ID. Pi and
	// OpenCode need a bound identity rather than the process provider.
	call.DisableMessaging = b == nil && s.host != "dsh"
	if b != nil {
		call.Surface = b.primary().provider.Surface()
		call.MessageProviderFactory = b.messageProvider
	}
	if s.host == "dsh" && p.Tool == "message" {
		// Only tracked delegations have an inbox in DSH. Keep asks blocking.
		var args map[string]any
		if json.Unmarshal(p.Args, &args) == nil && args["action"] == "ask" {
			if _, ok := args["return_if_busy"].(bool); ok {
				delete(args, "return_if_busy")
				p.Args, _ = json.Marshal(args)
			}
		}
	}
	switch p.Tool {
	case "spawn":
		if len(p.Args) > 0 {
			args, err := spawnArgs(p.Args, &call)
			if err != nil {
				return r.reject(-32602, err.Error())
			}
			p.Args = args
			if b != nil && b.owner.Load() != nil && call.SpawnExtra.Messaging != nil && *call.SpawnExtra.Messaging {
				call.ParentRunID, call.ParentSupervisorPath = b.owner.Load().identity.RunID, b.owner.Load().path
			}
			boundRun, boundPath := call.ParentRunID, call.ParentSupervisorPath
			call.OnUnboundParent = func(supervisorPath string) {
				if boundPath != "" {
					parentWarning = fmt.Sprintf("spawn targets supervisor %s, but the conversation's parent run %s lives on %s, so the child starts without a parent route", supervisorPath, boundRun, boundPath)
					return
				}
				parentWarning = fmt.Sprintf("spawn targets supervisor %s, but parent run %s has no bound supervisor route, so the child starts without a parent route", supervisorPath, boundRun)
			}
		}
	case "shutdown":
		var args struct {
			SupervisorID string `json:"supervisor_id"`
		}
		if len(p.Args) > 0 {
			_ = json.Unmarshal(p.Args, &args)
		}
		shutdownPath = s.core.SupervisorPath(args.SupervisorID)
	}
	result, err := s.core.ExecuteTool(ctx, p.Tool, p.Args, call)
	if errors.Is(err, mcpserver.ErrUnknownTool) {
		return r.reject(-32601, err.Error())
	}
	if err != nil {
		return r.reject(-32603, err.Error())
	}
	if p.Tool == "spawn" && parentWarning != "" {
		if structured, ok := result.Structured.(map[string]any); ok {
			if existing, _ := structured["parent_warning"].(string); existing == "" {
				structured["parent_warning"] = parentWarning
			}
		}
	}
	if p.Tool == "shutdown" && !result.IsError {
		s.unbindSupervisor(shutdownPath)
	}
	return r.reply(struct {
		Text       string `json:"text"`
		Structured any    `json:"structured,omitempty"`
		IsError    bool   `json:"is_error"`
		ErrorCode  string `json:"error_code,omitempty"`
	}{result.Text, result.Structured, result.IsError, result.ErrorCode})
}

// Remove only host fields. Core validates the remaining spawn schema and
// applies DefaultDir when the caller didn't supply dir.
func spawnArgs(raw json.RawMessage, call *mcpserver.CallContext) (json.RawMessage, error) {
	var args map[string]json.RawMessage
	if err := json.Unmarshal(raw, &args); err != nil {
		return nil, err
	}
	if _, ok := args["parent_run_id"]; ok {
		return nil, errors.New("parent_run_id requires a bound parent route")
	}
	if v := args["messaging"]; v != nil {
		if err := json.Unmarshal(v, &call.SpawnExtra.Messaging); err != nil {
			return nil, err
		}
	}
	for name, dst := range map[string]any{"wait": &call.SpawnExtra.Wait, "agent_profile": &call.SpawnExtra.AgentProfile, "session_id": &call.SpawnExtra.SessionID} {
		if v, ok := args[name]; ok {
			if err := json.Unmarshal(v, dst); err != nil {
				return nil, err
			}
			delete(args, name)
		}
	}
	return json.Marshal(args)
}
