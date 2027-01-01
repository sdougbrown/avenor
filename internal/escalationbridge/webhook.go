package escalationbridge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"
)

// DefaultWebhookTimeout bounds one webhook question POST.
const DefaultWebhookTimeout = 10 * time.Second

// AskWebhook POSTs a JSON question payload to the transport webhook. Redirects
// are refused on every status so the payload is never forwarded to a redirect
// target, and any non-2xx response is an error.
func AskWebhook(ctx context.Context, webhookURL string, payload any) error {
	return askWebhook(ctx, webhookURL, payload, DefaultWebhookTimeout)
}

func askWebhook(ctx context.Context, webhookURL string, payload any, timeout time.Duration) error {
	if timeout <= 0 {
		timeout = DefaultWebhookTimeout
	}
	body, err := marshalJSONNoEscape(payload)
	if err != nil {
		return fmt.Errorf("encode question payload: %w", err)
	}
	requestCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	request, err := http.NewRequestWithContext(requestCtx, http.MethodPost, webhookURL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("webhook request: %w", err)
	}
	request.Header.Set("Content-Type", "application/json")
	client := &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return errors.New("redirects refused")
		},
	}
	response, err := client.Do(request)
	if err != nil {
		if errors.Is(requestCtx.Err(), context.DeadlineExceeded) {
			return fmt.Errorf("webhook request timed out after %s: %w", timeout, err)
		}
		return fmt.Errorf("webhook request: %w", err)
	}
	defer response.Body.Close()
	_, _ = io.Copy(io.Discard, response.Body)
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return fmt.Errorf("webhook responded %d", response.StatusCode)
	}
	return nil
}

func marshalJSONNoEscape(value any) ([]byte, error) {
	var buffer bytes.Buffer
	encoder := json.NewEncoder(&buffer)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buffer.Bytes(), []byte("\n")), nil
}
