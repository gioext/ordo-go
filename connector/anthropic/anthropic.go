package anthropic

import (
	"context"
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
	// DefaultBaseURL is the default Anthropic REST API base URL.
	DefaultBaseURL = "https://api.anthropic.com/v1"
	// DefaultVersion is the default anthropic-version header sent to Anthropic APIs.
	DefaultVersion = "2023-06-01"
)

var _ connector.Provider = (*Client)(nil)

type clientConfig struct {
	baseURL    string
	version    string
	timeout    time.Duration
	httpClient *http.Client
	headers    map[string]string
}

// Option configures an Anthropic direct Client.
type Option func(*clientConfig)

// WithBaseURL overrides DefaultBaseURL.
func WithBaseURL(url string) Option {
	return func(c *clientConfig) {
		c.baseURL = strings.TrimRight(strings.TrimSpace(url), "/")
	}
}

// WithVersion overrides DefaultVersion for the anthropic-version header.
func WithVersion(version string) Option {
	return func(c *clientConfig) {
		c.version = strings.TrimSpace(version)
	}
}

// WithTimeout sets a client-level HTTP timeout (0 defers to the request ctx deadline).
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

// Client connects directly to Anthropic Messages API and implements connector.Provider for Claude.
type Client struct {
	apiKey     string
	baseURL    string
	version    string
	timeout    time.Duration
	httpClient *http.Client
	headers    map[string]string
}

// New constructs a validated Anthropic direct provider client.
func New(apiKey string, opts ...Option) (*Client, error) {
	if strings.TrimSpace(apiKey) == "" {
		return nil, fmt.Errorf("%w: anthropic apiKey is required", ordo.ErrInvalidConfig)
	}
	cfg := clientConfig{
		baseURL: DefaultBaseURL,
		version: DefaultVersion,
		headers: make(map[string]string),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.baseURL == "" {
		return nil, fmt.Errorf("%w: anthropic baseURL cannot be empty", ordo.ErrInvalidConfig)
	}
	if cfg.version == "" {
		cfg.version = DefaultVersion
	}
	if cfg.timeout < 0 {
		return nil, fmt.Errorf("%w: anthropic timeout must be >= 0", ordo.ErrInvalidConfig)
	}
	hc := cfg.httpClient
	if hc == nil {
		hc = &http.Client{Timeout: cfg.timeout}
	}
	return &Client{
		apiKey:     strings.TrimSpace(apiKey),
		baseURL:    cfg.baseURL,
		version:    cfg.version,
		timeout:    cfg.timeout,
		httpClient: hc,
		headers:    maps.Clone(cfg.headers),
	}, nil
}

// Model creates an ordo.Connector for an Anthropic Claude model.
// A leading "anthropic/" prefix is automatically normalized for direct API calls.
func (c *Client) Model(name string, opts ...connector.ModelOption) (ordo.Connector, error) {
	cfg, err := connector.ResolveModelConfig(name, opts)
	if err != nil {
		return nil, err
	}
	if cfg.Protocol != connector.ProtocolClaude {
		return nil, fmt.Errorf("%w: anthropic provider does not support protocol %q (model %q)", ordo.ErrInvalidConfig, cfg.Protocol, name)
	}
	return &modelConnector{
		client:    c,
		modelName: connector.StripVendorPrefix(name, "anthropic"),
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
	body, err := protocol.BuildClaudeRequest(m.modelName, true, req, m.cfg)
	if err != nil {
		return ordo.ModelResponse{}, err
	}
	headers := maps.Clone(m.client.headers)
	headers["x-api-key"] = m.client.apiKey
	headers["anthropic-version"] = m.client.version

	raw, respHeaders, err := protocol.PostJSON(ctx, m.client.httpClient, m.client.baseURL+"/messages", headers, body)
	reqID := ""
	if respHeaders != nil {
		reqID = strings.TrimSpace(respHeaders.Get("request-id"))
	}
	if err != nil {
		return ordo.ModelResponse{}, err
	}
	resp, err := protocol.ParseClaudeResponse(raw, m.modelName, reqID)
	resp.ElapsedMS = time.Since(start).Milliseconds()
	return resp, err
}
