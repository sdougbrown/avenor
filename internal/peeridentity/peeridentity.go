// Package peeridentity stores a top-level session peer's broker identity the
// way the harness plugins do: one mode-0600 record under
// `<AVENOR_HOME|~/.avenor>/peers/<host>/<session>/identity.json`.
package peeridentity

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/sdougbrown/avenor/internal/brokeradmin"
	"github.com/sdougbrown/avenor/internal/durablefile"
	"github.com/sdougbrown/avenor/internal/token"
)

const recordVersion = 1

// Record is the identity of one top-level peer session.
type Record struct {
	Version     int    `json:"version"`
	SessionID   string `json:"session_id"`
	BrokerURL   string `json:"broker_url"`
	RunID       string `json:"run_id"`
	RunToken    string `json:"run_token"`
	Label       string `json:"label,omitempty"`
	Provisioned bool   `json:"provisioned"`
	CreatedAt   int64  `json:"created_at"`
}

func avenorHome() string {
	if configured := os.Getenv("AVENOR_HOME"); configured != "" {
		return configured
	}
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return ""
	}
	return filepath.Join(home, ".avenor")
}

// Path returns the deterministic record path for one host conversation.
func Path(host, sessionID string) string {
	home := avenorHome()
	if home == "" || host == "" || !validSession(sessionID) {
		return ""
	}
	return filepath.Join(home, "peers", host, sessionID, "identity.json")
}

func validSession(id string) bool {
	if id == "" || id == "." || id == ".." {
		return false
	}
	for _, r := range id {
		if r == '/' || r == '\\' || r < 0x20 || r == 0x7f {
			return false
		}
	}
	return true
}

// Read loads one session's peer record; absent or malformed records read as
// not found so callers fall back to the local supervisor alone.
func Read(host, sessionID string) (Record, bool) {
	path := Path(host, sessionID)
	if path == "" {
		return Record{}, false
	}
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 {
		return Record{}, false
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return Record{}, false
	}
	var record Record
	if err := json.Unmarshal(raw, &record); err != nil {
		return Record{}, false
	}
	if record.BrokerURL == "" || record.RunID == "" || record.RunToken == "" {
		return Record{}, false
	}
	return record, true
}

// Write persists a peer record atomically with mode 0600.
func Write(host string, record Record) error {
	path := Path(host, record.SessionID)
	if path == "" {
		return fmt.Errorf("peer identity: invalid host or session id")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	record.Version = recordVersion
	record.Provisioned = false
	data, err := json.MarshalIndent(record, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return durablefile.WriteFileAtomic(path, durablefile.TempPattern(path), data, 0o600)
}

// Remove deletes a stored peer record, ignoring a missing one.
func Remove(host, sessionID string) error {
	path := Path(host, sessionID)
	if path == "" {
		return nil
	}
	err := os.Remove(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

// Register registers a top-level peer on the node's hub using its client
// config and returns the minted record. The caller owns retiring it and
// removing the stored record.
func Register(ctx context.Context, cfg brokeradmin.ClientConfig, host, sessionID, label string) (Record, error) {
	if cfg.BrokerURL == "" || cfg.NodeToken == "" {
		return Record{}, fmt.Errorf("peer identity: node client config is incomplete")
	}
	suffix, err := token.NewHex(3)
	if err != nil {
		return Record{}, err
	}
	runID := host + "-" + suffix
	body, err := json.Marshal(map[string]any{
		"run_id":     runID,
		"peer":       true,
		"node_token": cfg.NodeToken,
	})
	if err != nil {
		return Record{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.BrokerURL+"/register", bytes.NewReader(body))
	if err != nil {
		return Record{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return Record{}, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return Record{}, err
	}
	if resp.StatusCode != http.StatusOK {
		return Record{}, fmt.Errorf("peer identity: register refused (%d): %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var answer struct {
		RunID string `json:"run_id"`
		Token string `json:"token"`
	}
	if err := json.Unmarshal(raw, &answer); err != nil {
		return Record{}, err
	}
	if answer.RunID == "" || answer.Token == "" {
		return Record{}, fmt.Errorf("peer identity: register returned no run credential")
	}
	record := Record{
		SessionID: sessionID,
		BrokerURL: cfg.BrokerURL,
		RunID:     answer.RunID,
		RunToken:  answer.Token,
		Label:     label,
		CreatedAt: time.Now().Unix(),
	}
	if label != "" {
		_ = rename(ctx, record, label)
	}
	return record, nil
}

func rename(ctx context.Context, record Record, label string) error {
	body, err := json.Marshal(map[string]any{
		"run_id":  record.RunID,
		"token":   record.RunToken,
		"name":    label,
		"default": true,
	})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, record.BrokerURL+"/rename", bytes.NewReader(body))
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
		return fmt.Errorf("peer identity: rename refused (%d)", resp.StatusCode)
	}
	return nil
}

// Retire asks the hub to retire the peer, best effort.
func Retire(ctx context.Context, record Record) {
	if record.BrokerURL == "" || record.RunID == "" || record.RunToken == "" {
		return
	}
	body, _ := json.Marshal(map[string]any{"run_id": record.RunID, "token": record.RunToken})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, record.BrokerURL+"/retire", bytes.NewReader(body))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err == nil {
		_ = resp.Body.Close()
	}
}
