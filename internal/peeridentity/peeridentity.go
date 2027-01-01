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
	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/messaging/localhttp"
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
	if err := checkPeerRecordMode(info); err != nil {
		return Record{}, "", err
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
	if err != nil || parsed.Hostname() == "" || parsed.User != nil || parsed.ForceQuery || parsed.RawQuery != "" || parsed.Fragment != "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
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
	unlock, err := durablefile.Lock(path + ".lock")
	if err != nil {
		return err
	}
	defer unlock()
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
	unlock, err := durablefile.Lock(path + ".lock")
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer unlock()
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
	suffix, err := token.NewHex(3)
	if err != nil {
		return Record{}, err
	}
	return RegisterWithIdentity(ctx, cfg, host, sessionID, label, host+"-"+suffix, "")
}

// RegisterWithIdentity lets retries present the same credentials even when
// the original confirmation was lost. Empty runToken asks the broker to mint it.
func RegisterWithIdentity(ctx context.Context, cfg brokeradmin.ClientConfig, host, sessionID, label, runID, runToken string) (Record, error) {
	if err := validateBrokerURL(cfg.BrokerURL); err != nil {
		return Record{}, fmt.Errorf("peer identity: %w", err)
	}
	u, _ := url.Parse(cfg.BrokerURL)
	if cfg.NodeToken == "" && !loopbackHost(u.Hostname()) {
		return Record{}, errors.New("peer identity: node token required for remote broker")
	}
	if runID == "" || !messaging.ValidSessionID(sessionID) || !messaging.ValidSessionID(host) {
		return Record{}, errors.New("peer identity: invalid identity")
	}
	payload := map[string]any{"run_id": runID, "peer": true, "backend": host, "session_id": sessionID}
	if cfg.NodeToken != "" {
		payload["node_token"] = cfg.NodeToken
	}
	if runToken != "" {
		payload["token"] = runToken
	}
	cfg.BrokerURL = strings.TrimSuffix(cfg.BrokerURL, "/")
	body, err := json.Marshal(payload)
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
		var refusal struct {
			Code string `json:"code"`
		}
		_ = json.Unmarshal(raw, &refusal)
		return Record{}, &localhttp.BrokerError{Status: resp.StatusCode, Code: refusal.Code, Message: fmt.Sprintf("peer identity: register refused (%d)", resp.StatusCode)}
	}
	var answer struct {
		RunID string `json:"run_id"`
		Token string `json:"token"`
		Peer  bool   `json:"peer"`
	}
	if err := json.Unmarshal(raw, &answer); err != nil {
		return Record{}, err
	}
	if answer.RunID != runID || answer.Token == "" || (runToken != "" && (!answer.Peer || answer.Token != runToken)) {
		return Record{}, fmt.Errorf("peer identity: broker did not confirm chosen credentials")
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
	_ = RetireErr(ctx, record.BrokerURL, record.RunID, record.RunToken)
}

func RetireErr(ctx context.Context, brokerURL, runID, token string) error {
	if err := validateBrokerURL(brokerURL); err != nil {
		return err
	}
	t, err := localhttp.New("", messaging.LocalCredentials{BaseURL: brokerURL, RunID: runID, Token: token, Timeout: 5 * time.Second})
	if err != nil {
		return err
	}
	defer t.Close()
	return t.Retire(ctx)
}
