package brokeradmin

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/sdougbrown/avenor/internal/token"
)

const (
	defaultRequestTTL   = 10 * time.Minute
	defaultMaxPending   = 64
	pairingCodeAlphabet = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
	pairingCodeLength   = 8
)

// EnrollmentOptions configures the hub's pairing endpoints.
type EnrollmentOptions struct {
	Links      *LinkStore
	AdminToken string
	// BrokerURL reports the public URL an enrolled node should use to reach this hub.
	BrokerURL  func() string
	Now        func() time.Time
	RequestTTL time.Duration
	MaxPending int
}

type pendingRequest struct {
	ID          string
	Code        string
	PollToken   string
	Label       string
	Host        string
	RequestedAt time.Time
	ExpiresAt   time.Time
	Accepted    bool
	LinkToken   string
	EnrolledAt  time.Time
}

// Enrollment serves the hub-side pairing routes. Requests and accepted results
// live in memory; the issued node credentials are persisted in the LinkStore.
type Enrollment struct {
	links      *LinkStore
	adminToken string
	brokerURL  func() string
	now        func() time.Time
	ttl        time.Duration
	maxPending int

	mu     sync.Mutex
	byID   map[string]*pendingRequest
	byCode map[string]*pendingRequest
}

// NewEnrollment builds the enrollment service.
func NewEnrollment(opts EnrollmentOptions) (*Enrollment, error) {
	if opts.Links == nil {
		return nil, errors.New("enrollment needs a link store")
	}
	if strings.TrimSpace(opts.AdminToken) == "" {
		return nil, errors.New("enrollment needs an admin token")
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	ttl := opts.RequestTTL
	if ttl <= 0 {
		ttl = defaultRequestTTL
	}
	maxPending := opts.MaxPending
	if maxPending <= 0 {
		maxPending = defaultMaxPending
	}
	brokerURL := opts.BrokerURL
	if brokerURL == nil {
		brokerURL = func() string { return "" }
	}
	return &Enrollment{
		links:      opts.Links,
		adminToken: opts.AdminToken,
		brokerURL:  brokerURL,
		now:        now,
		ttl:        ttl,
		maxPending: maxPending,
		byID:       map[string]*pendingRequest{},
		byCode:     map[string]*pendingRequest{},
	}, nil
}

// ServeHTTP dispatches /broker/enroll/* requests.
func (e *Enrollment) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/broker/enroll/request":
		e.handleRequest(w, r)
	case "/broker/enroll/status":
		e.handleStatus(w, r)
	case "/broker/enroll/accept":
		e.handleAccept(w, r)
	case "/broker/enroll/pending":
		e.handlePending(w, r)
	default:
		writeEnrollError(w, http.StatusNotFound, "not_found", "unknown enrollment route")
	}
}

func (e *Enrollment) handleRequest(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeEnrollError(w, http.StatusMethodNotAllowed, "method_not_allowed", "use POST")
		return
	}
	var body struct {
		Label string `json:"label"`
		Host  string `json:"host"`
	}
	if !decodeEnrollBody(w, r, &body) {
		return
	}
	label := strings.TrimSpace(body.Label)
	if label == "" || len(label) > 128 || hasControl(label) {
		writeEnrollError(w, http.StatusBadRequest, "invalid_request", "label must be 1-128 printable characters")
		return
	}
	host := strings.TrimSpace(body.Host)
	if len(host) > 255 || hasControl(host) {
		writeEnrollError(w, http.StatusBadRequest, "invalid_request", "host must be at most 255 printable characters")
		return
	}
	now := e.now().UTC()
	e.mu.Lock()
	defer e.mu.Unlock()
	e.pruneLocked(now)
	pending := 0
	for _, req := range e.byID {
		if !req.Accepted {
			pending++
		}
	}
	if pending >= e.maxPending {
		writeEnrollError(w, http.StatusTooManyRequests, "too_many_requests", "too many pending enrollment requests")
		return
	}
	id, err := token.NewHex(12)
	if err != nil {
		writeEnrollError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	pollToken, err := token.NewHexToken()
	if err != nil {
		writeEnrollError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	code, err := e.uniqueCodeLocked()
	if err != nil {
		writeEnrollError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	req := &pendingRequest{
		ID:          id,
		Code:        code,
		PollToken:   pollToken,
		Label:       label,
		Host:        host,
		RequestedAt: now,
		ExpiresAt:   now.Add(e.ttl),
	}
	e.byID[id] = req
	e.byCode[normalizeCode(code)] = req
	writeEnrollJSON(w, http.StatusOK, map[string]any{
		"request_id": id,
		"code":       code,
		"poll_token": pollToken,
		"expires_at": req.ExpiresAt.Format(time.RFC3339),
	})
}

func (e *Enrollment) handleStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeEnrollError(w, http.StatusMethodNotAllowed, "method_not_allowed", "use POST")
		return
	}
	var body struct {
		RequestID string `json:"request_id"`
		PollToken string `json:"poll_token"`
	}
	if !decodeEnrollBody(w, r, &body) {
		return
	}
	now := e.now().UTC()
	e.mu.Lock()
	e.pruneLocked(now)
	req := e.byID[body.RequestID]
	if req == nil || subtle.ConstantTimeCompare([]byte(body.PollToken), []byte(req.PollToken)) != 1 {
		e.mu.Unlock()
		writeEnrollError(w, http.StatusNotFound, "not_found", "enrollment request not found")
		return
	}
	accepted := req.Accepted
	linkToken := req.LinkToken
	label := req.Label
	e.mu.Unlock()
	if !accepted {
		writeEnrollJSON(w, http.StatusOK, map[string]any{"status": "pending"})
		return
	}
	parentURL := e.brokerURL()
	if parentURL == "" {
		writeEnrollError(w, http.StatusServiceUnavailable, "service_unavailable", "hub broker URL is unavailable")
		return
	}
	writeEnrollJSON(w, http.StatusOK, map[string]any{
		"status":     "accepted",
		"label":      label,
		"broker_url": parentURL,
		"node_token": linkToken,
	})
}

func (e *Enrollment) handleAccept(w http.ResponseWriter, r *http.Request) {
	if !e.authorizeAdmin(w, r) {
		return
	}
	if r.Method != http.MethodPost {
		writeEnrollError(w, http.StatusMethodNotAllowed, "method_not_allowed", "use POST")
		return
	}
	var body struct {
		Code string `json:"code"`
	}
	if !decodeEnrollBody(w, r, &body) {
		return
	}
	code := normalizeCode(body.Code)
	now := e.now().UTC()
	e.mu.Lock()
	e.pruneLocked(now)
	req := e.byCode[code]
	if req == nil {
		e.mu.Unlock()
		writeEnrollError(w, http.StatusNotFound, "not_found", "no pending enrollment matches that code")
		return
	}
	if req.Accepted {
		result := map[string]any{
			"accepted":    true,
			"request_id":  req.ID,
			"label":       req.Label,
			"host":        req.Host,
			"enrolled_at": req.EnrolledAt.Format(time.RFC3339),
		}
		e.mu.Unlock()
		writeEnrollJSON(w, http.StatusOK, result)
		return
	}
	linkToken, err := token.NewHexToken()
	if err != nil {
		e.mu.Unlock()
		writeEnrollError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	if err := e.links.Add(req.Label, req.Host, linkToken, now); err != nil {
		e.mu.Unlock()
		writeEnrollError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	req.Accepted = true
	req.LinkToken = linkToken
	req.EnrolledAt = now
	result := map[string]any{
		"accepted":    true,
		"request_id":  req.ID,
		"label":       req.Label,
		"host":        req.Host,
		"enrolled_at": now.Format(time.RFC3339),
	}
	e.mu.Unlock()
	writeEnrollJSON(w, http.StatusOK, result)
}

func (e *Enrollment) handlePending(w http.ResponseWriter, r *http.Request) {
	if !e.authorizeAdmin(w, r) {
		return
	}
	if r.Method != http.MethodGet {
		writeEnrollError(w, http.StatusMethodNotAllowed, "method_not_allowed", "use GET")
		return
	}
	now := e.now().UTC()
	e.mu.Lock()
	e.pruneLocked(now)
	rows := make([]map[string]any, 0, len(e.byID))
	for _, req := range e.byID {
		if req.Accepted {
			continue
		}
		rows = append(rows, map[string]any{
			"request_id":   req.ID,
			"code":         req.Code,
			"label":        req.Label,
			"host":         req.Host,
			"requested_at": req.RequestedAt.Format(time.RFC3339),
			"expires_at":   req.ExpiresAt.Format(time.RFC3339),
		})
	}
	e.mu.Unlock()
	sort.Slice(rows, func(i, j int) bool {
		return rows[i]["requested_at"].(string) < rows[j]["requested_at"].(string)
	})
	writeEnrollJSON(w, http.StatusOK, map[string]any{"requests": rows})
}

func (e *Enrollment) authorizeAdmin(w http.ResponseWriter, r *http.Request) bool {
	const prefix = "Bearer "
	auth := r.Header.Get("Authorization")
	if !strings.HasPrefix(auth, prefix) {
		writeEnrollError(w, http.StatusUnauthorized, "unauthorized", "missing admin credential")
		return false
	}
	presented := strings.TrimSpace(auth[len(prefix):])
	if subtle.ConstantTimeCompare([]byte(presented), []byte(e.adminToken)) != 1 {
		writeEnrollError(w, http.StatusUnauthorized, "unauthorized", "invalid admin credential")
		return false
	}
	return true
}

func (e *Enrollment) uniqueCodeLocked() (string, error) {
	raw := make([]byte, pairingCodeLength)
	for attempt := 0; attempt < 16; attempt++ {
		if _, err := rand.Read(raw); err != nil {
			return "", fmt.Errorf("generate pairing code: %w", err)
		}
		code := make([]byte, pairingCodeLength)
		for i, b := range raw {
			code[i] = pairingCodeAlphabet[int(b)%len(pairingCodeAlphabet)]
		}
		formatted := string(code[:4]) + "-" + string(code[4:])
		if e.byCode[normalizeCode(formatted)] == nil {
			return formatted, nil
		}
	}
	return "", errors.New("could not allocate a unique pairing code")
}

func (e *Enrollment) pruneLocked(now time.Time) {
	for id, req := range e.byID {
		if now.After(req.ExpiresAt) {
			delete(e.byID, id)
			delete(e.byCode, normalizeCode(req.Code))
		}
	}
}

func normalizeCode(code string) string {
	var b strings.Builder
	for _, r := range strings.ToUpper(code) {
		if r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func hasControl(s string) bool {
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			return true
		}
	}
	return false
}

func decodeEnrollBody(w http.ResponseWriter, r *http.Request, dst any) bool {
	const maxBody = 16 << 10
	decoder := json.NewDecoder(io.LimitReader(r.Body, maxBody+1))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		writeEnrollError(w, http.StatusBadRequest, "invalid_request", "request body is invalid")
		return false
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		writeEnrollError(w, http.StatusBadRequest, "invalid_request", "request body must contain one JSON value")
		return false
	}
	return true
}

func writeEnrollJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func writeEnrollError(w http.ResponseWriter, status int, code, message string) {
	writeEnrollJSON(w, status, map[string]any{
		"error": message,
		"code":  code,
	})
}
