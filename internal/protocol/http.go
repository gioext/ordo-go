package protocol

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/gioext/ordo-go"
)

// PostJSON sends a JSON POST request and classifies auth/config HTTP errors (401/403)
// as fatal infrastructure errors while treating 429/5xx and transport timeouts as item-level errors.
func PostJSON(
	ctx context.Context,
	client *http.Client,
	url string,
	headers map[string]string,
	body any,
) ([]byte, http.Header, error) {
	payload, err := json.Marshal(body)
	if err != nil {
		return nil, nil, ordo.Fatal(fmt.Errorf("marshal request: %w", err))
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))
	if err != nil {
		return nil, nil, ordo.Fatal(fmt.Errorf("build request: %w", err))
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()

	respBytes, readErr := io.ReadAll(resp.Body)
	if readErr != nil {
		return nil, resp.Header, fmt.Errorf("read response body: %w", readErr)
	}

	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return nil, resp.Header, ordo.Fatal(fmt.Errorf("provider authentication failed (HTTP %d): %s", resp.StatusCode, snippet(respBytes)))
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, resp.Header, fmt.Errorf("provider HTTP %d: %s", resp.StatusCode, snippet(respBytes))
	}
	return respBytes, resp.Header, nil
}

// DownloadBytes fetches binary content (e.g. a generated PNG URL) over HTTP.
func DownloadBytes(ctx context.Context, client *http.Client, url string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, fmt.Errorf("build download request: %w", err)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read download body: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("download HTTP %d: %s", resp.StatusCode, snippet(b))
	}
	return b, nil
}

func snippet(b []byte) string {
	s := strings.TrimSpace(string(b))
	if len(s) > 300 {
		return s[:300] + "..."
	}
	return s
}

func dataURI(img ordo.Image) string {
	mime := strings.TrimSpace(img.MIMEType)
	if mime == "" {
		mime = "image/png"
	}
	return "data:" + mime + ";base64," + base64.StdEncoding.EncodeToString(img.Data)
}

func resolveThinking(req ordo.ThinkingLevel, def ordo.ThinkingLevel) ordo.ThinkingLevel {
	if req != ordo.ThinkingDefault {
		return req
	}
	if def != ordo.ThinkingDefault {
		return def
	}
	return ordo.ThinkingHigh
}

// ParseJSONOutput validates and cleans model text output into a json.RawMessage.
func ParseJSONOutput(text string) (json.RawMessage, error) {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		return nil, fmt.Errorf("empty model output")
	}
	raw := json.RawMessage(trimmed)
	if !json.Valid(raw) {
		return nil, fmt.Errorf("model output is not valid JSON: %s", snippet([]byte(trimmed)))
	}
	return raw, nil
}
