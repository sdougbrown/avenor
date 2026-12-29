package mcpserver

import (
	"context"
	"encoding/json"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/sdougbrown/avenor/internal/messaging/router"
	"github.com/sdougbrown/avenor/internal/toolerr"
)

// handleAvenorPeers is a thin MCP adapter over the shared peers executor. This
// surface owns only its rendering: the list block, the rename triple, or last's
// text plus structured object.
func (s *Server) handleAvenorPeers(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	raw, binding, err := splitPeerFile(toolArguments(req))
	if err != nil {
		return toolErrorResult(&router.ToolError{Code: "invalid_request", Message: err.Error(), Facts: map[string]string{}})
	}
	call := s.callContext()
	call.MessageProviderFactory = s.messageProviderFactory(binding, true)
	res, err := s.coreForCall().executePeers(ctx, raw, call)
	if err != nil {
		return nil, err
	}
	return toolResultToCallResult(res), nil
}

func (s *Server) handleAvenorGroup(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	raw, binding, err := splitPeerFile(toolArguments(req))
	if err != nil {
		return toolErrorResult(&router.ToolError{Code: "invalid_request", Message: err.Error()})
	}
	unbound := &router.ToolError{Code: "refused", Message: "Group calls require a bound broker peer."}
	if binding.file == "" && s.hostBind == nil {
		return toolErrorResult(unbound)
	}
	call := s.callContext()
	call.MessageProviderFactory = s.messageProviderFactory(binding, true)
	res, err := s.coreForCall().executeGroup(ctx, raw, call)
	if err != nil {
		return nil, err
	}
	return toolResultToCallResult(res), nil
}

// handleAvenorMessage routes the merged message tool through the shared router.
// The rendered sentence is the tool's text content and the result object is its
// structured content, matching the other surfaces that answer this tool.
func (s *Server) handleAvenorMessage(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	raw, binding, err := splitPeerFile(toolArguments(req))
	if err != nil {
		return toolErrorResult(&router.ToolError{Code: "invalid_request", Message: err.Error(), Facts: map[string]string{}})
	}
	call := s.callContext()
	call.MessageProviderFactory = s.messageProviderFactory(messageBinding(binding), messageAction(raw) != "resume")
	res, err := s.coreForCall().executeMessage(ctx, raw, call)
	if err != nil {
		return nil, err
	}
	return toolResultToCallResult(res), nil
}

// toolErrorResult renders one merged tool's typed error the way every surface
// does: the rendered sentence as content, the same object as structured
// content, and the error flag set so a client branching on it sees the failure.
// Both routers raise the shared tool error, so one mapping serves them. Any
// other error goes back to the JSON-RPC layer.
func toolErrorResult(err error) (*mcp.CallToolResult, error) {
	object, message, ok := toolerr.ToolFailure(err)
	if !ok {
		return nil, err
	}
	return &mcp.CallToolResult{
		Content:           []mcp.Content{&mcp.TextContent{Text: message}},
		StructuredContent: object,
		IsError:           true,
	}, nil
}

// toolArguments returns the raw call arguments, treating an omitted arguments
// object as the empty one so the router applies the peers default action.
func toolArguments(req *mcp.CallToolRequest) json.RawMessage {
	if req == nil || req.Params == nil || len(req.Params.Arguments) == 0 {
		return json.RawMessage("{}")
	}
	return req.Params.Arguments
}

// messageBinding is the peer binding the message tool honors: the one whose
// host binds that tool, and none otherwise.
func messageBinding(binding peerBinding) peerBinding {
	for _, h := range peerHosts {
		if h.host == binding.host && !h.message {
			return peerBinding{}
		}
	}
	return binding
}

// messageProviderFactory adapts this server's MCP-only identity hooks (peer
// record files and the launch-bound host conversation) into a per-call
// provider factory, leaving Core without any host or peer state.
func (s *Server) messageProviderFactory(binding peerBinding, peerAllowed bool) MessageProviderFactory {
	return func(ctx context.Context, raw json.RawMessage) (router.Provider, string, func(), error) {
		surface, handled, err := s.overrideMessageSurface(ctx, raw, binding, peerAllowed)
		if err != nil {
			return nil, "", nil, err
		}
		if !handled {
			return nil, "", nil, nil
		}
		return surface.provider, surface.supervisorPath, surface.cleanup, nil
	}
}
