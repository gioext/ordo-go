package openai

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
	// DefaultBaseURL is the default OpenAI REST API base URL.
	DefaultBaseURL = "https://api.openai.com/v1"
)

var _ connector.Provider = (*Client)(nil)

type clientConfig struct {
	baseURL    string
	timeout    time.Duration
	httpClient *http.Client
	headers    map[string]string
}

// Option configures an OpenAI direct Client.
type Option func(*clientConfig)

// WithBaseURL overrides DefaultBaseURL.
func WithBaseURL(url string) Option {
	return func(c *clientConfig) {
		c.baseURL = strings.TrimRight(strings.TrimSpace(url), "/")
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

// Client connects directly to OpenAI REST APIs and implements connector.Provider
// for GPT (Responses API) and GPT Images.
type Client struct {
	apiKey     string
	baseURL    string
	timeout    time.Duration
	httpClient *http.Client
	headers    map[string]string
}

// New constructs a validated OpenAI direct provider client.
func New(apiKey string, opts ...Option) (*Client, error) {
	if strings.TrimSpace(apiKey) == "" {
		return nil, fmt.Errorf("%w: openai apiKey is required", ordo.ErrInvalidConfig)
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
		return nil, fmt.Errorf("%w: openai baseURL cannot be empty", ordo.ErrInvalidConfig)
	}
	if cfg.timeout < 0 {
		return nil, fmt.Errorf("%w: openai timeout must be >= 0", ordo.ErrInvalidConfig)
	}
	hc := cfg.httpClient
	if hc == nil {
		hc = &http.Client{Timeout: cfg.timeout}
	}
	return &Client{
		apiKey:     strings.TrimSpace(apiKey),
		baseURL:    cfg.baseURL,
		timeout:    cfg.timeout,
		httpClient: hc,
		headers:    maps.Clone(cfg.headers),
	}, nil
}

// Model creates an ordo.Connector for an OpenAI GPT or GPT Image model.
// A leading "openai/" prefix is automatically normalized for direct API calls.
func (c *Client) Model(name string, opts ...connector.ModelOption) (ordo.Connector, error) {
	cfg, err := connector.ResolveModelConfig(name, opts)
	if err != nil {
		return nil, err
	}
	if cfg.Protocol != connector.ProtocolGPT && cfg.Protocol != connector.ProtocolGPTImage {
		return nil, fmt.Errorf("%w: openai provider does not support protocol %q (model %q)", ordo.ErrInvalidConfig, cfg.Protocol, name)
	}
	return &modelConnector{
		client:    c,
		modelName: connector.StripVendorPrefix(name, "openai"),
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
	headers := maps.Clone(m.client.headers)
	headers["Authorization"] = "Bearer " + m.client.apiKey

	switch m.cfg.Protocol {
	case connector.ProtocolGPT:
		body, err := protocol.BuildGPTRequest(m.modelName, true, req, m.cfg)
		if err != nil {
			return ordo.ModelResponse{}, err
		}
		raw, respHeaders, err := protocol.PostJSON(ctx, m.client.httpClient, m.client.baseURL+"/responses", headers, body)
		reqID := ""
		if respHeaders != nil {
			reqID = strings.TrimSpace(respHeaders.Get("x-request-id"))
		}
		if err != nil {
			return ordo.ModelResponse{}, err
		}
		resp, err := protocol.ParseGPTResponse(raw, m.modelName, reqID, req.WebSearch || m.cfg.WebSearch)
		resp.ElapsedMS = time.Since(start).Milliseconds()
		return resp, err

	case connector.ProtocolGPTImage:
		body, ratio, err := protocol.BuildOpenAIDirectImageRequest(m.modelName, req, m.cfg)
		if err != nil {
			return ordo.ModelResponse{}, err
		}
		raw, respHeaders, err := protocol.PostJSON(ctx, m.client.httpClient, m.client.baseURL+"/images/generations", headers, body)
		reqID := ""
		if respHeaders != nil {
			reqID = strings.TrimSpace(respHeaders.Get("x-request-id"))
		}
		if err != nil {
			return ordo.ModelResponse{}, err
		}
		pngBytes, downloadURL, err := protocol.ParseOpenAIDirectImageResponse(raw)
		if err != nil {
			return ordo.ModelResponse{}, err
		}
		if len(pngBytes) == 0 && downloadURL != "" {
			pngBytes, err = protocol.DownloadBytes(ctx, m.client.httpClient, downloadURL)
			if err != nil {
				return ordo.ModelResponse{}, err
			}
		}
		resp, err := protocol.FinalizeImageResponse(pngBytes, ratio, m.modelName, reqID, ordo.TokenUsage{})
		resp.ElapsedMS = time.Since(start).Milliseconds()
		return resp, err

	default:
		return ordo.ModelResponse{}, ordo.Fatal(fmt.Errorf("%w: unsupported openai protocol %q", ordo.ErrInvalidConfig, m.cfg.Protocol))
	}
}
