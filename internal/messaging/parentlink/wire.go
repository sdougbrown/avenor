package parentlink

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/messaging/internal/httpbase"
)

// Parent broker routes this link drives.
const (
	pathRegister   = "/parent/register"
	pathDeregister = "/parent/deregister"
	pathRelay      = "/relay"
	pathSend       = "/send"
	pathWait       = "/wait_reply"
	pathWithdraw   = "/cancel_message"
	pathSessions   = "/sessions"
	pathLast       = "/last_message"
)

// ErrUnsupportedParentProtocol reports a parent broker that answered without
// the messaging envelope this link reads.
var ErrUnsupportedParentProtocol = fmt.Errorf(
	"%w: the peer broker does not speak the parent messaging protocol",
	messaging.ErrUnsupportedProtocol,
)

// envelope is one parent broker response. Every field is optional so a response
// carries only the operation's result, plus its code class on failure. The
// parent protocol this link speaks is recorded in testdata/parent_wire.json.
type envelope struct {
	TargetStatus     string                   `json:"target_status"`
	Outcome          messaging.Outcome        `json:"outcome"`
	Code             string                   `json:"code"`
	Error            string                   `json:"error"`
	MessageID        string                   `json:"message_id"`
	FromRunID        string                   `json:"from_run_id"`
	Sender           string                   `json:"sender"`
	Kind             string                   `json:"kind"`
	Payload          json.RawMessage          `json:"payload"`
	Generation       string                   `json:"generation"`
	Sessions         []json.RawMessage        `json:"sessions"`
	Conversations    []messaging.Conversation `json:"conversations"`
	BranchGroups     map[string][]string      `json:"branch_groups,omitempty"`
	LastMessageTimes map[string]int64         `json:"last_message_times"`
	PeersError       string                   `json:"peers_error"`
	// RunKeys reports the run ID the parent addresses each claimed run by: the
	// parent returns a key for every claimed run, since every claim is
	// namespaced by the branch that claims it.
	RunKeys map[string]string `json:"run_keys,omitempty"`
	Fence   *httpbase.Fence   `json:"fence"`
}

// decode reads one parent response. A response that carries a wire code or an
// outcome describes its own result; one that carries neither is classified by
// its status, because the broker's auth layer answers before a messaging
// handler does.
func decode(status int, raw []byte) (envelope, error) {
	body := envelope{}
	if trimmed := bytes.TrimSpace(raw); len(trimmed) > 0 && trimmed[0] == '{' {
		if err := json.Unmarshal(trimmed, &body); err != nil {
			return envelope{}, fmt.Errorf("%w: %v", ErrUnsupportedParentProtocol, err)
		}
	}
	switch {
	case body.Code != "":
		typed := messaging.WireErrorFor(body.Code)
		if typed == nil {
			return body, fmt.Errorf("%w: the peer broker reported the unknown code %q", ErrUnsupportedParentProtocol, body.Code)
		}
		if body.Error != "" {
			return body, fmt.Errorf("%w: %s", typed, body.Error)
		}
		return body, typed
	case body.Outcome != "":
		return body, nil
	default:
		return body, statusFailure(status, body)
	}
}

// statusFailure classifies a response the messaging envelope does not describe.
func statusFailure(status int, body envelope) error {
	if status >= 200 && status < 300 {
		return nil
	}
	detail := ""
	if body.Error != "" {
		detail = ": " + body.Error
	}
	switch status {
	case http.StatusUnauthorized:
		return fmt.Errorf("%w: the peer broker rejected the credentials", messaging.ErrAuthRejected)
	case http.StatusForbidden:
		return fmt.Errorf("%w: the peer broker refused the request%s", messaging.ErrNotAskTarget, detail)
	case http.StatusNotFound:
		return fmt.Errorf("%w: the peer broker cannot reach the target%s", messaging.ErrTargetUnavailable, detail)
	case http.StatusBadRequest:
		return fmt.Errorf("%w: the peer broker refused the request%s", messaging.ErrInvalidRequest, detail)
	}
	return fmt.Errorf("%w: the peer broker answered %d%s", ErrParentUnavailable, status, detail)
}

// remoteReadFailure classifies a read that could not reach the broker holding
// the run, or that broker's own failure, as messaging.ErrRemoteReadFailed. Every
// other error is a verdict about the run and passes through.
func remoteReadFailure(err error) error {
	if errors.Is(err, ErrParentUnavailable) {
		return fmt.Errorf("%w: %v", messaging.ErrRemoteReadFailed, err)
	}
	return err
}

// decodePeerLast reads one /last_message response, whichever broker answered it.
func decodePeerLast(status int, raw []byte) (messaging.PeerLast, error) {
	if _, err := decode(status, raw); err != nil {
		return messaging.PeerLast{}, err
	}
	var body struct {
		RunID       string `json:"run_id"`
		Label       string `json:"label"`
		HasRecord   bool   `json:"has_record"`
		FinalOutput string `json:"final_output"`
		StopReason  string `json:"stop_reason"`
		Truncated   bool   `json:"final_output_truncated"`
		At          int64  `json:"at"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		return messaging.PeerLast{}, fmt.Errorf("%w: %v", ErrUnsupportedParentProtocol, err)
	}
	return messaging.PeerLast{
		RunID:      body.RunID,
		Label:      body.Label,
		HasRecord:  body.HasRecord,
		Text:       body.FinalOutput,
		StopReason: body.StopReason,
		Truncated:  body.Truncated,
		At:         body.At,
	}, nil
}

// outcomeOf reports the outcome a response carries, for a caller that received
// an error alongside it.
func (e envelope) outcomeOf() messaging.Outcome {
	if e.Outcome != "" {
		return e.Outcome
	}
	if e.Code != "" {
		return messaging.WireOutcomeFor(e.Code)
	}
	return messaging.OutcomePossiblyPending
}

// sendOutcomeOf reports the send verdict a failed send response carries.
func (e envelope) sendOutcomeOf() messaging.Outcome {
	if e.Code != "" {
		if outcome := messaging.SendOutcomeFor(e.Code); outcome != "" {
			return outcome
		}
	}
	if messaging.IsSendOutcome(e.Outcome) {
		return e.Outcome
	}
	return messaging.OutcomePossiblyPending
}

// fenceAck maps the wire fence to the shared acknowledgement.
func (e envelope) fenceAck() messaging.FenceAck {
	if e.Fence == nil {
		return messaging.FenceAck{}
	}
	return e.Fence.Ack()
}
