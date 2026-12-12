package cloudflare

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"strings"
	"time"

	"github.com/gioext/ordo-go"
)

const (
	// DefaultBaseURL is the default Cloudflare API v4 base URL.
	DefaultBaseURL = "https://api.cloudflare.com/client/v4"
	// DefaultMaxOutputTokens is the default max output token limit for GPT, Claude, and Gemini.
	DefaultMaxOutputTokens = 128000
	// DefaultThinking is the default reasoning level for built-in connectors.
	DefaultThinking = ThinkingHigh
	// DefaultPromptCache enables provider-side prompt caching (Claude cache_control) by default.
	DefaultPromptCache = true
	// DefaultAspectRatio is the default aspect ratio for image generation models.
	DefaultAspectRatio = AspectRatio16x9
	// DefaultImageQuality is the default quality tier for GPT Images.
	DefaultImageQuality = "high"
	// DefaultImageResolution is the default resolution tier for Gemini NanoBanana.
	DefaultImageResolution = "1K"
)

// ThinkingLevel controls the reasoning intensity sent to Cloudflare AI Gateway models.
type ThinkingLevel string

const (
	ThinkingLow    ThinkingLevel = "low"
	ThinkingMedium ThinkingLevel = "medium"
	ThinkingHigh   ThinkingLevel = "high"
)

func (t ThinkingLevel) isValid() bool {
	switch t {
	case ThinkingLow, ThinkingMedium, ThinkingHigh:
		return true
	default:
		return false
	}
}

// Protocol identifies the wire format handled by Cloudflare AI Gateway.
type Protocol string

const (
	ProtocolAuto       Protocol = ""
	ProtocolGPT        Protocol = "gpt"
	ProtocolClaude     Protocol = "claude"
	ProtocolGemini     Protocol = "gemini"
	ProtocolGPTImage   Protocol = "gpt-image"
	ProtocolNanoBanana Protocol = "nano-banana"
)

// ClientOption configures a Cloudflare AI Gateway Client.
type ClientOption func(*clientConfig)

type clientConfig struct {
	baseURL    string
	timeout    time.Duration
	httpClient *http.Client
	headers    map[string]string
}

// WithBaseURL overrides DefaultBaseURL.
func WithBaseURL(url string) ClientOption {
	return func(c *clientConfig) {
		c.baseURL = strings.TrimRight(strings.TrimSpace(url), "/")
	}
}

// WithTimeout sets a client-level HTTP timeout (0 defers to the request ctx deadline).
func WithTimeout(d time.Duration) ClientOption {
	return func(c *clientConfig) {
		c.timeout = d
	}
}

// WithHTTPClient provides a custom *http.Client.
func WithHTTPClient(hc *http.Client) ClientOption {
	return func(c *clientConfig) {
		c.httpClient = hc
	}
}

// WithHeader adds a custom HTTP header to every request.
func WithHeader(key, value string) ClientOption {
	return func(c *clientConfig) {
		if c.headers == nil {
			c.headers = make(map[string]string)
		}
		c.headers[key] = value
	}
}

// Client connects to Cloudflare AI Gateway (/client/v4/accounts/{account}/ai/run).
type Client struct {
	accountID  string
	apiToken   string
	baseURL    string
	timeout    time.Duration
	httpClient *http.Client
	headers    map[string]string
}

// New constructs a validated Cloudflare AI Gateway client.
func New(accountID, apiToken string, opts ...ClientOption) (*Client, error) {
	if strings.TrimSpace(accountID) == "" {
		return nil, fmt.Errorf("%w: cloudflare accountID is required", ordo.ErrInvalidConfig)
	}
	if strings.TrimSpace(apiToken) == "" {
		return nil, fmt.Errorf("%w: cloudflare apiToken is required", ordo.ErrInvalidConfig)
	}

	cfg := clientConfig{
		baseURL: DefaultBaseURL,
		headers: make(map[string]string),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.baseURL == "" {
		return nil, fmt.Errorf("%w: cloudflare baseURL cannot be empty", ordo.ErrInvalidConfig)
	}
	if cfg.timeout < 0 {
		return nil, fmt.Errorf("%w: cloudflare timeout must be >= 0", ordo.ErrInvalidConfig)
	}
	hc := cfg.httpClient
	if hc == nil {
		hc = &http.Client{Timeout: cfg.timeout}
	}

	return &Client{
		accountID:  strings.TrimSpace(accountID),
		apiToken:   strings.TrimSpace(apiToken),
		baseURL:    cfg.baseURL,
		timeout:    cfg.timeout,
		httpClient: hc,
		headers:    maps.Clone(cfg.headers),
	}, nil
}

// ModelOption configures a text/vision LLM connector created by Client.Model.
type ModelOption func(*modelConfig)

type modelConfig struct {
	protocol        Protocol
	thinking        ThinkingLevel
	maxOutputTokens int
	promptCache     *bool
	webSearch       bool
}

func (c modelConfig) promptCacheEnabled() bool {
	if c.promptCache == nil {
		return DefaultPromptCache
	}
	return *c.promptCache
}

// WithProtocol explicitly selects the wire protocol instead of inferring it from the model name.
func WithProtocol(p Protocol) ModelOption {
	return func(c *modelConfig) {
		c.protocol = p
	}
}

// WithThinking sets the reasoning level for this model connector (default ThinkingHigh).
func WithThinking(level ThinkingLevel) ModelOption {
	return func(c *modelConfig) {
		c.thinking = level
	}
}

// WithMaxOutputTokens overrides DefaultMaxOutputTokens (128000).
func WithMaxOutputTokens(n int) ModelOption {
	return func(c *modelConfig) {
		c.maxOutputTokens = n
	}
}

// WithPromptCache toggles explicit prompt cache control (used by Claude; default true).
func WithPromptCache(enabled bool) ModelOption {
	return func(c *modelConfig) {
		v := enabled
		c.promptCache = &v
	}
}

// WithWebSearch enables provider web search by default for this model connector.
func WithWebSearch(enabled bool) ModelOption {
	return func(c *modelConfig) {
		c.webSearch = enabled
	}
}

// Model creates an ordo.Connector for a text/vision LLM
// (e.g. "openai/gpt-6-luna", "anthropic/claude-sonnet-5.5", "google/gemini-4-neon").
// For image generation models, use Client.ImageModel instead.
func (c *Client) Model(name string, opts ...ModelOption) (ordo.Connector, error) {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return nil, fmt.Errorf("%w: model name is required", ordo.ErrInvalidConfig)
	}
	cfg := modelConfig{
		thinking: DefaultThinking,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.protocol == ProtocolAuto {
		p, err := detectProtocol(trimmed)
		if err != nil {
			return nil, err
		}
		cfg.protocol = p
	}
	switch cfg.protocol {
	case ProtocolGPT, ProtocolClaude, ProtocolGemini:
	case ProtocolGPTImage, ProtocolNanoBanana:
		return nil, fmt.Errorf("%w: %q is an image generation model; use Client.ImageModel instead", ordo.ErrInvalidConfig, trimmed)
	default:
		return nil, fmt.Errorf("%w: unsupported text model protocol %q", ordo.ErrInvalidConfig, cfg.protocol)
	}
	if !cfg.thinking.isValid() {
		return nil, fmt.Errorf("%w: invalid thinking level %q", ordo.ErrInvalidConfig, cfg.thinking)
	}
	if cfg.maxOutputTokens < 0 {
		return nil, fmt.Errorf("%w: maxOutputTokens must be >= 0", ordo.ErrInvalidConfig)
	}
	if cfg.maxOutputTokens == 0 {
		cfg.maxOutputTokens = DefaultMaxOutputTokens
	}
	return &modelConnector{
		client:    c,
		modelName: trimmed,
		cfg:       cfg,
	}, nil
}

type modelConnector struct {
	client    *Client
	modelName string
	cfg       modelConfig
}

func (m *modelConnector) Call(ctx context.Context, req ordo.ModelRequest) (ordo.ModelResponse, error) {
	start := time.Now()
	switch m.cfg.protocol {
	case ProtocolGPT:
		native, err := buildGPTRequest(req, m.cfg)
		if err != nil {
			return ordo.ModelResponse{}, err
		}
		raw, reqID, err := m.client.run(ctx, m.modelName, native)
		if err != nil {
			return ordo.ModelResponse{}, err
		}
		resp, err := parseGPTResponse(raw, m.modelName, reqID, req.WebSearch || m.cfg.webSearch)
		resp.ElapsedMS = time.Since(start).Milliseconds()
		return resp, err

	case ProtocolClaude:
		native, err := buildClaudeRequest(req, m.cfg)
		if err != nil {
			return ordo.ModelResponse{}, err
		}
		raw, reqID, err := m.client.run(ctx, m.modelName, native)
		if err != nil {
			return ordo.ModelResponse{}, err
		}
		resp, err := parseClaudeResponse(raw, m.modelName, reqID)
		resp.ElapsedMS = time.Since(start).Milliseconds()
		return resp, err

	case ProtocolGemini:
		native, err := buildGeminiRequest(req, m.cfg)
		if err != nil {
			return ordo.ModelResponse{}, err
		}
		raw, reqID, err := m.client.run(ctx, m.modelName, native)
		if err != nil {
			return ordo.ModelResponse{}, err
		}
		resp, err := parseGeminiResponse(raw, m.modelName, reqID, req.WebSearch || m.cfg.webSearch)
		resp.ElapsedMS = time.Since(start).Milliseconds()
		return resp, err

	default:
		return ordo.ModelResponse{}, ordo.Fatal(fmt.Errorf("%w: unsupported protocol %q", ordo.ErrInvalidConfig, m.cfg.protocol))
	}
}

func detectProtocol(modelName string) (Protocol, error) {
	lower := strings.ToLower(strings.TrimSpace(modelName))
	if lower == "" {
		return "", fmt.Errorf("%w: empty model name", ordo.ErrInvalidConfig)
	}
	if strings.Contains(lower, "gpt-image") {
		return ProtocolGPTImage, nil
	}
	if strings.Contains(lower, "nano-banana") {
		return ProtocolNanoBanana, nil
	}
	if strings.HasPrefix(lower, "openai/") ||
		strings.HasPrefix(lower, "gpt-") ||
		strings.HasPrefix(lower, "o1") ||
		strings.HasPrefix(lower, "o3") ||
		strings.HasPrefix(lower, "o4") {
		return ProtocolGPT, nil
	}
	if strings.HasPrefix(lower, "anthropic/") || strings.HasPrefix(lower, "claude-") {
		return ProtocolClaude, nil
	}
	if strings.HasPrefix(lower, "google/") || strings.HasPrefix(lower, "gemini-") {
		return ProtocolGemini, nil
	}
	return "", fmt.Errorf("%w: cannot detect protocol for model %q (use WithProtocol to specify explicitly)", ordo.ErrInvalidConfig, modelName)
}

func (c *Client) run(ctx context.Context, model string, input any) ([]byte, string, error) {
	url := fmt.Sprintf("%s/accounts/%s/ai/run", c.baseURL, c.accountID)
	headers := maps.Clone(c.headers)
	headers["Authorization"] = "Bearer " + c.apiToken
	if deadline, ok := ctx.Deadline(); ok {
		if rem := time.Until(deadline); rem > 0 {
			headers["cf-aig-request-timeout"] = fmt.Sprintf("%d", rem.Milliseconds())
		}
	} else if c.timeout > 0 {
		headers["cf-aig-request-timeout"] = fmt.Sprintf("%d", c.timeout.Milliseconds())
	}

	raw, respHeaders, err := postJSON(ctx, c.httpClient, url, headers, map[string]any{
		"model": model,
		"input": input,
	})
	reqID := ""
	if respHeaders != nil {
		if v := strings.TrimSpace(respHeaders.Get("cf-aig-log-id")); v != "" {
			reqID = v
		} else if v := strings.TrimSpace(respHeaders.Get("cf-ray")); v != "" {
			reqID = v
		}
	}
	if err != nil {
		return nil, reqID, err
	}

	var envelope struct {
		Success bool            `json:"success"`
		Result  json.RawMessage `json:"result"`
		Errors  []struct {
			Code    any    `json:"code"`
			Message string `json:"message"`
		} `json:"errors"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return nil, reqID, fmt.Errorf("decode cloudflare envelope: %w", err)
	}
	if !envelope.Success {
		msg := "cloudflare gateway returned success=false"
		if len(envelope.Errors) > 0 && envelope.Errors[0].Message != "" {
			msg = fmt.Sprintf("cloudflare error (%v): %s", envelope.Errors[0].Code, envelope.Errors[0].Message)
		}
		err := fmt.Errorf("%s", msg)
		if !isTransientOrItemError(msg) {
			return nil, reqID, ordo.Fatal(err)
		}
		return nil, reqID, err
	}
	if len(envelope.Result) == 0 {
		return nil, reqID, fmt.Errorf("cloudflare gateway returned empty result")
	}

	var asyncCheck struct {
		State  string          `json:"state"`
		Result json.RawMessage `json:"result"`
		Error  any             `json:"error"`
	}
	if err := json.Unmarshal(envelope.Result, &asyncCheck); err == nil && asyncCheck.State != "" {
		if asyncCheck.State != "Completed" {
			msg := fmt.Sprintf("cloudflare execution state %s: %v", asyncCheck.State, asyncCheck.Error)
			err := fmt.Errorf("%s", msg)
			if isConfigurationError(msg) {
				return nil, reqID, ordo.Fatal(err)
			}
			return nil, reqID, err
		}
		if len(asyncCheck.Result) == 0 {
			return nil, reqID, fmt.Errorf("cloudflare completed state missing nested result")
		}
		return asyncCheck.Result, reqID, nil
	}
	return envelope.Result, reqID, nil
}

func postJSON(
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
		if isPermanentTransportError(err) {
			return nil, nil, ordo.Fatal(err)
		}
		return nil, nil, err
	}
	defer resp.Body.Close()

	respBytes, readErr := io.ReadAll(resp.Body)
	if readErr != nil {
		return nil, resp.Header, fmt.Errorf("read response body: %w", readErr)
	}

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return respBytes, resp.Header, nil
	}

	bodyText := snippet(respBytes)
	baseErr := fmt.Errorf("provider HTTP %d: %s", resp.StatusCode, bodyText)
	switch resp.StatusCode {
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound:
		return nil, resp.Header, ordo.Fatal(baseErr)
	case http.StatusBadRequest, http.StatusUnprocessableEntity:
		if isItemInputError(bodyText) {
			return nil, resp.Header, baseErr
		}
		return nil, resp.Header, ordo.Fatal(baseErr)
	default:
		// 408, 429, 5xx are treated as transient/item-level errors.
		return nil, resp.Header, baseErr
	}
}

func downloadBytes(ctx context.Context, client *http.Client, url string) ([]byte, error) {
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

func isItemInputError(msg string) bool {
	lower := strings.ToLower(msg)
	for _, needle := range []string{
		"context_length_exceeded",
		"maximum context length",
		"prompt is too long",
		"token limit",
		"content_policy",
		"safety",
		"moderation",
		"blocked",
	} {
		if strings.Contains(lower, needle) {
			return true
		}
	}
	return false
}

func isTransientOrItemError(msg string) bool {
	if isItemInputError(msg) {
		return true
	}
	lower := strings.ToLower(msg)
	for _, needle := range []string{
		"rate limit",
		"too many requests",
		"timeout",
		"timed out",
		"temporarily",
		"unavailable",
		"overloaded",
		"429",
		"500",
		"502",
		"503",
		"504",
	} {
		if strings.Contains(lower, needle) {
			return true
		}
	}
	return false
}

func isConfigurationError(msg string) bool {
	lower := strings.ToLower(msg)
	for _, needle := range []string{
		"invalid_request_error",
		"invalid schema",
		"unknown model",
		"model not found",
		"unauthorized",
		"forbidden",
		"authentication",
	} {
		if strings.Contains(lower, needle) {
			return true
		}
	}
	return false
}

func snippet(b []byte) string {
	s := strings.TrimSpace(string(b))
	if len(s) > 300 {
		return s[:300] + "..."
	}
	return s
}

func isPermanentTransportError(err error) bool {
	var (
		unknownAuth x509.UnknownAuthorityError
		hostErr     x509.HostnameError
		certInv     x509.CertificateInvalidError
	)
	return errors.As(err, &unknownAuth) || errors.As(err, &hostErr) || errors.As(err, &certInv)
}

func validateImages(imgs []ordo.Image) error {
	for i, img := range imgs {
		if strings.TrimSpace(img.MIMEType) == "" {
			return ordo.Fatal(fmt.Errorf("%w: image[%d] mime_type is required", ordo.ErrInvalidConfig, i))
		}
		if len(img.Data) == 0 {
			return ordo.Fatal(fmt.Errorf("%w: image[%d] data is required", ordo.ErrInvalidConfig, i))
		}
	}
	return nil
}

func dataURI(img ordo.Image) string {
	return "data:" + strings.TrimSpace(img.MIMEType) + ";base64," + base64.StdEncoding.EncodeToString(img.Data)
}
