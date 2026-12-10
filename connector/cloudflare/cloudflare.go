package cloudflare

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"strings"
	"time"

	"github.com/gioext/ordo-go"
	"github.com/gioext/ordo-go/connector"
	"github.com/gioext/ordo-go/internal/protocol"
)

const (
	// DefaultBaseURL is the default Cloudflare API v4 base URL.
	DefaultBaseURL = "https://api.cloudflare.com/client/v4"
)

var _ connector.Provider = (*Client)(nil)

type clientConfig struct {
	baseURL    string
	timeout    time.Duration
	httpClient *http.Client
	headers    map[string]string
}

// Option configures a Cloudflare AI Gateway Client.
type Option func(*clientConfig)

// WithBaseURL overrides DefaultBaseURL (e.g. for proxies or tests).
func WithBaseURL(url string) Option {
	return func(c *clientConfig) {
		c.baseURL = strings.TrimRight(strings.TrimSpace(url), "/")
	}
}

// WithTimeout sets a client-level HTTP timeout (0 defers to the request ctx deadline, e.g. Step.CallTimeout).
func WithTimeout(d time.Duration) Option {
	return func(c *clientConfig) {
		c.timeout = d
	}
}

// WithHTTPClient provides a custom *http.Client.
func WithHTTPClient(hc *http.Client) Option {
	return func(c *clientConfig) {
		c.httpClient = hc
	}
}

// WithHeader adds a custom HTTP header to every request.
func WithHeader(key, value string) Option {
	return func(c *clientConfig) {
		if c.headers == nil {
			c.headers = make(map[string]string)
		}
		c.headers[key] = value
	}
}

// Client connects to Cloudflare AI Gateway (/client/v4/accounts/{account}/ai/run)
// and implements connector.Provider for GPT, Claude, Gemini, GPT Images, and Gemini NanoBanana.
type Client struct {
	accountID  string
	apiToken   string
	baseURL    string
	timeout    time.Duration
	httpClient *http.Client
	headers    map[string]string
}

// New constructs a validated Cloudflare AI Gateway provider client.
func New(accountID, apiToken string, opts ...Option) (*Client, error) {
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

// Model creates an ordo.Connector for the given model ID (e.g. "openai/gpt-6-luna",
// "anthropic/claude-sonnet-5.5", "google/gemini-4-neon", "openai/gpt-image-2.6-sunburst",
// "google/nano-banana-3"), inferring the protocol automatically from the model name.
func (c *Client) Model(name string, opts ...connector.ModelOption) (ordo.Connector, error) {
	cfg, err := connector.ResolveModelConfig(name, opts)
	if err != nil {
		return nil, err
	}
	return &modelConnector{
		client:    c,
		modelName: strings.TrimSpace(name),
		cfg:       cfg,
	}, nil
}

type modelConnector struct {
	client    *Client
	modelName string
	cfg       connector.ModelConfig
}

func (m *modelConnector) Call(ctx context.Context, req ordo.ModelRequest) (ordo.ModelResponse, error) {
	start := time.Now()
	switch m.cfg.Protocol {
	case connector.ProtocolGPT:
		native, err := protocol.BuildGPTRequest(m.modelName, false, req, m.cfg)
		if err != nil {
			return ordo.ModelResponse{}, err
		}
		raw, reqID, err := m.client.run(ctx, m.modelName, native)
		if err != nil {
			return ordo.ModelResponse{}, err
		}
		resp, err := protocol.ParseGPTResponse(raw, m.modelName, reqID, req.WebSearch || m.cfg.WebSearch)
		resp.ElapsedMS = time.Since(start).Milliseconds()
		return resp, err

	case connector.ProtocolClaude:
		native, err := protocol.BuildClaudeRequest(m.modelName, false, req, m.cfg)
		if err != nil {
			return ordo.ModelResponse{}, err
		}
		raw, reqID, err := m.client.run(ctx, m.modelName, native)
		if err != nil {
			return ordo.ModelResponse{}, err
		}
		resp, err := protocol.ParseClaudeResponse(raw, m.modelName, reqID)
		resp.ElapsedMS = time.Since(start).Milliseconds()
		return resp, err

	case connector.ProtocolGemini:
		native, err := protocol.BuildGeminiRequest(req, m.cfg)
		if err != nil {
			return ordo.ModelResponse{}, err
		}
		raw, reqID, err := m.client.run(ctx, m.modelName, native)
		if err != nil {
			return ordo.ModelResponse{}, err
		}
		resp, err := protocol.ParseGeminiResponse(raw, m.modelName, reqID, req.WebSearch || m.cfg.WebSearch)
		resp.ElapsedMS = time.Since(start).Milliseconds()
		return resp, err

	case connector.ProtocolGPTImage, connector.ProtocolNanoBanana:
		native, ratio, err := protocol.BuildCloudflareImageRequest(m.cfg.Protocol, req, m.cfg)
		if err != nil {
			return ordo.ModelResponse{}, err
		}
		raw, reqID, err := m.client.run(ctx, m.modelName, native)
		if err != nil {
			return ordo.ModelResponse{}, err
		}
		var imgRes struct {
			Image string `json:"image"`
		}
		if err := json.Unmarshal(raw, &imgRes); err != nil {
			return ordo.ModelResponse{}, fmt.Errorf("decode cloudflare image result: %w", err)
		}
		if strings.TrimSpace(imgRes.Image) == "" {
			return ordo.ModelResponse{}, fmt.Errorf("cloudflare image response missing image URL")
		}
		pngBytes, err := protocol.DownloadBytes(ctx, m.client.httpClient, imgRes.Image)
		if err != nil {
			return ordo.ModelResponse{}, err
		}
		resp, err := protocol.FinalizeImageResponse(pngBytes, ratio, m.modelName, reqID, ordo.TokenUsage{})
		resp.ElapsedMS = time.Since(start).Milliseconds()
		return resp, err

	default:
		return ordo.ModelResponse{}, ordo.Fatal(fmt.Errorf("%w: unsupported protocol %q", ordo.ErrInvalidConfig, m.cfg.Protocol))
	}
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

	raw, respHeaders, err := protocol.PostJSON(ctx, c.httpClient, url, headers, map[string]any{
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
		return nil, reqID, fmt.Errorf("%s", msg)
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
			return nil, reqID, fmt.Errorf("cloudflare execution state %s: %v", asyncCheck.State, asyncCheck.Error)
		}
		if len(asyncCheck.Result) == 0 {
			return nil, reqID, fmt.Errorf("cloudflare completed state missing nested result")
		}
		return asyncCheck.Result, reqID, nil
	}
	return envelope.Result, reqID, nil
}
