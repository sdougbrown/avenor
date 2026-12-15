package feed

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"time"
)

const (
	// pooObserveTimeout is poo's own observer deadline: the server sends a
	// heartbeat every 30 seconds, so two minutes of silence is a dead socket.
	pooObserveTimeout = 2 * time.Minute
	// pooObserveRetry spaces the reconnects to a socket that went away.
	pooObserveRetry = 2 * time.Second
	// pooActivityPostTimeout bounds one heartbeat to the broker.
	pooActivityPostTimeout = 5 * time.Second
)

// PooActivity publishes one poo session's activity to the run it is bound
// to. poo's observer socket sends the whole roster of observable sessions on
// connect and after every change; this keeps the session's own row and sends a
// heartbeat whenever its activity changed.
type PooActivity struct {
	// Socket is the observer socket poo resolved for `session:observe_socket`.
	Socket string
	// SessionID is the poo session the feed runs beside.
	SessionID string
	// BrokerURL, RunID and Token are the bound run's credentials.
	BrokerURL string
	RunID     string
	Token     string
	// Log receives diagnostics.
	Log io.Writer
}

// pooObservedRow is the part of poo's observer row the activity reads.
type pooObservedRow struct {
	SessionID          string `json:"session_id"`
	WorkingDir         string `json:"working_dir"`
	Admission          string `json:"admission"`
	PendingPermissions int    `json:"pending_permissions"`
}

type pooActivityBody struct {
	RunID             string `json:"run_id"`
	Token             string `json:"token"`
	Backend           string `json:"backend"`
	SessionID         string `json:"session_id"`
	Dir               string `json:"dir"`
	Status            string `json:"status"`
	PendingPermission bool   `json:"pending_permission"`
}

// Run follows the socket until ctx ends, reconnecting after a disconnect.
func (p PooActivity) Run(ctx context.Context) {
	if p.Log == nil {
		p.Log = io.Discard
	}
	var last *pooActivityBody
	for ctx.Err() == nil {
		if err := p.follow(ctx, &last); err != nil && ctx.Err() == nil {
			fmt.Fprintf(p.Log, "feed broker: poo activity: %v\n", err)
		}
		select {
		case <-ctx.Done():
		case <-time.After(pooObserveRetry):
		}
	}
}

func (p PooActivity) follow(ctx context.Context, last **pooActivityBody) error {
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "unix", p.Socket)
	if err != nil {
		return err
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	decoder := json.NewDecoder(conn)
	for {
		if err := conn.SetReadDeadline(time.Now().Add(pooObserveTimeout)); err != nil {
			return err
		}
		var msg struct {
			Method string `json:"method"`
			Params struct {
				Sessions []pooObservedRow `json:"sessions"`
			} `json:"params"`
		}
		if err := decoder.Decode(&msg); err != nil {
			return err
		}
		if msg.Method != "observe/update" {
			continue
		}
		for _, row := range msg.Params.Sessions {
			if row.SessionID != p.SessionID {
				continue
			}
			body := p.activity(row)
			if *last != nil && **last == body {
				break
			}
			if err := p.publish(ctx, body); err != nil {
				fmt.Fprintf(p.Log, "feed broker: poo activity: %v\n", err)
				break
			}
			*last = &body
			break
		}
	}
}

func (p PooActivity) activity(row pooObservedRow) pooActivityBody {
	status := "idle"
	switch row.Admission {
	case "busy":
		status = "running"
	case "closing", "broken":
		status = "ended"
	}
	return pooActivityBody{
		RunID: p.RunID, Token: p.Token, Backend: "poo", SessionID: row.SessionID, Dir: row.WorkingDir,
		Status: status, PendingPermission: status != "ended" && row.PendingPermissions > 0,
	}
}

func (p PooActivity) publish(ctx context.Context, body pooActivityBody) error {
	encoded, err := json.Marshal(body)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, pooActivityPostTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.BrokerURL+"/heartbeat", bytes.NewReader(encoded))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("the broker refused the activity: %s", resp.Status)
	}
	return nil
}
