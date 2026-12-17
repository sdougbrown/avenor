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
	"net"
	"net/http"
	"net/url"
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

// ReadFile validates one record path under host's peer directory. The MCP host
// reader uses the same validation so both readers accept exactly one contract.
func ReadFile(file, host string) (Record, string, error) {
	clean := filepath.Clean(file)
	if filepath.Base(clean) != "identity.json" {
		return Record{}, "", fmt.Errorf("not a peer record")
	}
	dir := filepath.Dir(clean)
	session := filepath.Base(dir)
	if filepath.Base(filepath.Dir(dir)) != host || filepath.Base(filepath.Dir(filepath.Dir(dir))) != "peers" {
		return Record{}, "", fmt.Errorf("not under the %s peer records", host)
	}
	info, err := os.Lstat(clean)
	if err != nil {
		return Record{}, "", err
	}
	if !info.Mode().IsRegular() {
		return Record{}, "", fmt.Errorf("peer record is not a regular file")
	}
	if info.Mode().Perm()&0o077 != 0 {
		return Record{}, "", fmt.Errorf("peer record is readable by other users")
	}
	raw, err := os.ReadFile(clean)
	if err != nil {
		return Record{}, "", err
	}
	var record Record
	if err := json.Unmarshal(raw, &record); err != nil {
		return Record{}, "", fmt.Errorf("peer record is not valid JSON")
	}
	if record.Version != recordVersion {
		return Record{}, "", fmt.Errorf("unsupported peer record version %d", record.Version)
	}
	if record.SessionID != session {
		return Record{}, "", fmt.Errorf("peer record names session %q, not %q", record.SessionID, session)
	}
	if record.RunID == "" || record.RunToken == "" {
		return Record{}, "", fmt.Errorf("peer record carries no run credential")
	}
	if err := validateBrokerURL(record.BrokerURL); err != nil {
		return Record{}, "", err
	}
	return record, dir, nil
}

func validateBrokerURL(raw string) error {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return fmt.Errorf("peer record carries no broker URL")
	}
	if parsed.Scheme == "http" && !loopbackHost(parsed.Hostname()) {
		return fmt.Errorf("peer record carries a non-loopback plaintext broker URL")
	}
	return nil
}

func loopbackHost(host string) bool {
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// Read loads one session's peer record; absent or malformed records read as
// not found so callers fall back to the local supervisor alone.
func Read(host, sessionID string) (Record, bool) {
	path := Path(host, sessionID)
	if path == "" {
		return Record{}, false
	}
	record, _, err := ReadFile(path, host)
	if err != nil {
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

// RemoveIfRun deletes the stored record only when it still names runID.
func RemoveIfRun(host, sessionID, runID string) error {
	path := Path(host, sessionID)
	if path == "" {
		return nil
	}
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var stored Record
	if err := json.Unmarshal(raw, &stored); err != nil || stored.RunID != runID {
		return nil
	}
	return Remove(host, sessionID)
}

// Register registers a top-level peer on the node's hub using its client
// config and returns the minted record. The caller owns retiring it and
// removing the stored record.
func Register(ctx context.Context, cfg brokeradmin.ClientConfig, host, sessionID, label string) (Record, error) {
	if cfg.BrokerURL == "" || cfg.NodeToken == "" {
		return Record{}, fmt.Errorf("peer identity: node client config is incomplete")
	}
	if err := validateBrokerURL(cfg.BrokerURL); err != nil {
		return Record{}, fmt.Errorf("peer identity: %w", err)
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
		"backend":    host,
		"session_id": sessionID,
	})
	if err != nil {
		return Record{}, err
	}
	reqCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, cfg.BrokerURL+"/register", bytes.NewReader(body))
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
		CreatedAt: time.Now().UnixMilli(),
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
	reqCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, record.BrokerURL+"/rename", bytes.NewReader(body))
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
	retireCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(retireCtx, http.MethodPost, record.BrokerURL+"/retire", bytes.NewReader(body))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err == nil {
		_ = resp.Body.Close()
	}
}
