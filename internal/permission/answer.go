package permission

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/sdougbrown/avenor/internal/durablefile"
)

// Response is one answer to a request the file handler has already published
// beside its base.
type Response struct {
	// OptionID is the option the answer selects, and must be one the request
	// offers: a caller answering with an id the model never saw is answering a
	// different question.
	OptionID string
	// Message is the free text the blocked model reads in the decided call's
	// result.
	Message string
	// Cancelled records the answer as a cancellation rather than a selection.
	Cancelled bool
	// Force replaces a response that is already there.
	Force bool
}

// ErrRequestMissing reports that no request is published at the base the
// caller named: either the run never asked, or its resolver already took an
// answer and cleaned up.
var ErrRequestMissing = errors.New("permission request file does not exist")

// ErrOptionNotOffered reports an answer the published request cannot express.
// Valid carries the ids it does offer, in the order the request lists them.
type ErrOptionNotOffered struct {
	OptionID string
	Valid    []string
}

func (e *ErrOptionNotOffered) Error() string {
	if len(e.Valid) == 0 {
		return fmt.Sprintf("option %q is not in the offered set; no options were offered", e.OptionID)
	}
	return fmt.Sprintf("option %q is not in the offered set; valid options: %s", e.OptionID, strings.Join(e.Valid, ", "))
}

// ErrRequestMalformed reports a request file this package cannot read as one:
// the caller pointed at something that is not a published request.
var ErrRequestMalformed = errors.New("permission request file is malformed")

// ErrMessageRequired reports an answer that selects an option the request asks
// a message for.
var ErrMessageRequired = errors.New("permission option requires a message")

// ErrResponseExists reports a response already at the path under a request
// that did not ask for it to be replaced.
var ErrResponseExists = errors.New("permission response already exists")

// wireOption is one option the request offers.
type wireOption struct {
	OptionID        string `json:"optionId"`
	Kind            string `json:"kind"`
	RequiresMessage bool   `json:"requiresMessage"`
}

// wireRequest is the part of the published request this package reads.
type wireRequest struct {
	Options []wireOption `json:"options"`
}

// wireResponse is what the handler parses back off disk.
type wireResponse struct {
	Outcome  string `json:"outcome"`
	OptionID string `json:"option_id"`
	Message  string `json:"message"`
}

// Respond writes base's response file for the request published beside it. The
// option is held to the request's own set, so the file the handler reads and
// the question the model was asked cannot disagree.
func Respond(base string, response Response) error {
	requestPath, responsePath := FilePaths(base)
	data, err := os.ReadFile(requestPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%w: %s", ErrRequestMissing, requestPath)
		}
		return fmt.Errorf("read %s: %w", requestPath, err)
	}
	var request wireRequest
	if err := json.Unmarshal(data, &request); err != nil {
		return fmt.Errorf("%w: parse %s: %v", ErrRequestMalformed, requestPath, err)
	}
	valid := make([]string, 0, len(request.Options))
	var chosen *wireOption
	for _, option := range request.Options {
		if option.OptionID == "" {
			continue
		}
		valid = append(valid, option.OptionID)
		if option.OptionID == response.OptionID {
			option := option
			chosen = &option
		}
	}
	if chosen == nil {
		return &ErrOptionNotOffered{OptionID: response.OptionID, Valid: valid}
	}
	// The option decides whether the answer needs words, the same way the
	// handler's own reply path reads it: the model reads that text in the
	// decided call's result, so an empty one leaves it a decision with no
	// reason.
	if chosen.RequiresMessage && response.Message == "" {
		return fmt.Errorf("%w: option_id %q", ErrMessageRequired, response.OptionID)
	}

	outcome := "selected"
	if response.Cancelled {
		outcome = "cancelled"
	}
	var buf bytes.Buffer
	encoder := json.NewEncoder(&buf)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(wireResponse{
		Outcome:  outcome,
		OptionID: response.OptionID,
		Message:  response.Message,
	}); err != nil {
		return fmt.Errorf("marshal response: %w", err)
	}

	// A uniquely-named temp file is linked into place, so an existing response
	// is never replaced, or renamed over it under Force.
	write := durablefile.WriteFileAtomic
	if !response.Force {
		write = durablefile.WriteFileAtomicExclusive
	}
	if err := write(responsePath, durablefile.TempPattern(responsePath), buf.Bytes(), 0o600); err != nil {
		if !response.Force && errors.Is(err, os.ErrExist) {
			return fmt.Errorf("%w: %s", ErrResponseExists, responsePath)
		}
		return fmt.Errorf("write %s: %w", responsePath, err)
	}
	return nil
}
