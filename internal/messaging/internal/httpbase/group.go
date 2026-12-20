package httpbase

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strconv"

	"github.com/sdougbrown/avenor/internal/messaging"
)

// DoGroup sends exactly one operation. Credentials belong to the transport,
// never to the request supplied by a caller or downstream broker.
func (c *Client) DoGroup(ctx context.Context, base string, r messaging.GroupRequest, run, token string, headers http.Header) (messaging.GroupResponse, error) {
	var result messaging.GroupResponse
	path := base + "/groups"
	if r.Action != "list" {
		if !messaging.ValidGroupName(r.Group) {
			return result, messaging.ErrInvalidRequest
		}
		path += "/" + r.Group + "/"
	}
	var req *http.Request
	var err error
	switch r.Action {
	case "list", "read":
		q := url.Values{"scope": {r.Scope}}
		if r.Limit != 0 {
			q.Set("limit", strconv.Itoa(r.Limit))
		}
		if r.Action == "list" {
			q.Set("cursor", r.Cursor)
			q.Set("include_closed", strconv.FormatBool(r.IncludeClosed))
		} else {
			path += "posts"
			q.Set("after_seq", strconv.FormatUint(r.AfterSeq, 10))
		}
		req, err = http.NewRequest(http.MethodGet, path+"?"+q.Encode(), nil)
	case "join", "leave", "posts", "summary", "close":
		raw, e := json.Marshal(struct {
			messaging.GroupMutation
			RunID string `json:"run_id"`
			Token string `json:"token"`
		}{r.GroupMutation, run, token})
		if e != nil {
			return result, e
		}
		req, err = http.NewRequest(http.MethodPost, path+r.Action, bytes.NewReader(raw))
	default:
		return result, messaging.ErrInvalidRequest
	}
	if err != nil {
		return result, err
	}
	for k, vs := range headers {
		for _, v := range vs {
			req.Header.Add(k, v)
		}
	}
	if r.IsRead() {
		req.Header.Set(messaging.HeaderRunID, run)
		req.Header.Set(messaging.HeaderRunToken, token)
	} else {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Accept", "application/json")
	result.Status, result.Body, err = c.Do(ctx, req, 0)
	return result, err
}
