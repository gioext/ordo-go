package connector

import (
	"fmt"
	"strings"

	"github.com/gioext/ordo-go"
)

const (
	// DefaultMaxOutputTokens is the default max output tokens for GPT, Claude, and Gemini models.
	DefaultMaxOutputTokens = 128000
	// DefaultThinking is the default thinking level when not overridden by ModelRequest.
	DefaultThinking = ordo.ThinkingHigh
	// DefaultPromptCache enables provider-side prompt caching (e.g. Claude cache_control) by default.
	DefaultPromptCache = true
	// DefaultAspectRatio is the default aspect ratio for image generation models.
	DefaultAspectRatio = ordo.AspectRatio16x9
	// DefaultImageQuality is the default quality tier for GPT Images.
	DefaultImageQuality = "high"
	// DefaultImageResolution is the default resolution tier for Gemini NanoBanana.
	DefaultImageResolution = "1K"
)

// Provider is the unified interface implemented by every built-in provider client
// (connector/cloudflare, connector/openai, connector/anthropic, connector/google).
type Provider interface {
	Model(name string, opts ...ModelOption) (ordo.Connector, error)
}

// Protocol identifies the wire format handled by a built-in connector.
type Protocol string

const (
	ProtocolAuto       Protocol = ""
	ProtocolGPT        Protocol = "gpt"
	ProtocolClaude     Protocol = "claude"
	ProtocolGemini     Protocol = "gemini"
	ProtocolGPTImage   Protocol = "gpt-image"
	ProtocolNanoBanana Protocol = "nano-banana"
)

// IsValid reports whether p is a recognized protocol value.
func (p Protocol) IsValid() bool {
	switch p {
	case ProtocolAuto, ProtocolGPT, ProtocolClaude, ProtocolGemini, ProtocolGPTImage, ProtocolNanoBanana:
		return true
	default:
		return false
	}
}

// ModelConfig holds resolved per-model options with defaults applied.
type ModelConfig struct {
	Protocol        Protocol
	Thinking        ordo.ThinkingLevel
	MaxOutputTokens int
	PromptCache     *bool
	AspectRatio     ordo.AspectRatio
	ImageQuality    string
	ImageResolution string
	WebSearch       bool
}

// ModelOption configures a connector created by Provider.Model.
type ModelOption func(*ModelConfig)

// WithProtocol explicitly selects the wire protocol instead of inferring it from the model name.
func WithProtocol(p Protocol) ModelOption {
	return func(c *ModelConfig) {
		c.Protocol = p
	}
}

// WithThinking sets the default thinking level for this model connector.
func WithThinking(level ordo.ThinkingLevel) ModelOption {
	return func(c *ModelConfig) {
		c.Thinking = level
	}
}

// WithMaxOutputTokens overrides the default max output token limit.
func WithMaxOutputTokens(n int) ModelOption {
	return func(c *ModelConfig) {
		c.MaxOutputTokens = n
	}
}

// WithPromptCache toggles explicit prompt cache control (used by Claude).
func WithPromptCache(enabled bool) ModelOption {
	return func(c *ModelConfig) {
		v := enabled
		c.PromptCache = &v
	}
}

// WithAspectRatio overrides the default image aspect ratio (16:9, 2:3, 1:1).
func WithAspectRatio(ratio ordo.AspectRatio) ModelOption {
	return func(c *ModelConfig) {
		c.AspectRatio = ratio
	}
}

// WithImageQuality overrides the GPT Image quality setting (default "high").
func WithImageQuality(quality string) ModelOption {
	return func(c *ModelConfig) {
		c.ImageQuality = quality
	}
}

// WithImageResolution overrides the NanoBanana resolution setting (default "1K").
func WithImageResolution(res string) ModelOption {
	return func(c *ModelConfig) {
		c.ImageResolution = res
	}
}

// WithWebSearch enables provider web search by default for this model connector.
func WithWebSearch(enabled bool) ModelOption {
	return func(c *ModelConfig) {
		c.WebSearch = enabled
	}
}

// ResolveModelConfig validates and applies defaults to ModelOptions.
func ResolveModelConfig(modelName string, opts []ModelOption) (ModelConfig, error) {
	if strings.TrimSpace(modelName) == "" {
		return ModelConfig{}, fmt.Errorf("%w: model name is required", ordo.ErrInvalidConfig)
	}
	cfg := ModelConfig{
		Thinking:        DefaultThinking,
		AspectRatio:     DefaultAspectRatio,
		ImageQuality:    DefaultImageQuality,
		ImageResolution: DefaultImageResolution,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if !cfg.Protocol.IsValid() {
		return ModelConfig{}, fmt.Errorf("%w: unknown protocol %q", ordo.ErrInvalidConfig, cfg.Protocol)
	}
	if cfg.Protocol == ProtocolAuto {
		p, err := DetectProtocol(modelName)
		if err != nil {
			return ModelConfig{}, err
		}
		cfg.Protocol = p
	}
	if cfg.MaxOutputTokens < 0 {
		return ModelConfig{}, fmt.Errorf("%w: maxOutputTokens must be >= 0", ordo.ErrInvalidConfig)
	}
	if cfg.MaxOutputTokens == 0 {
		switch cfg.Protocol {
		case ProtocolGPT, ProtocolClaude, ProtocolGemini:
			cfg.MaxOutputTokens = DefaultMaxOutputTokens
		}
	}
	if cfg.PromptCache == nil {
		v := DefaultPromptCache
		cfg.PromptCache = &v
	}
	switch cfg.Thinking {
	case ordo.ThinkingDefault, ordo.ThinkingLow, ordo.ThinkingMedium, ordo.ThinkingHigh:
	default:
		return ModelConfig{}, fmt.Errorf("%w: invalid thinking level %q", ordo.ErrInvalidConfig, cfg.Thinking)
	}
	switch cfg.AspectRatio {
	case ordo.AspectRatioDefault, ordo.AspectRatio16x9, ordo.AspectRatio2x3, ordo.AspectRatio1x1:
	default:
		return ModelConfig{}, fmt.Errorf("%w: invalid aspect ratio %q", ordo.ErrInvalidConfig, cfg.AspectRatio)
	}
	if strings.TrimSpace(cfg.ImageQuality) == "" {
		cfg.ImageQuality = DefaultImageQuality
	}
	if strings.TrimSpace(cfg.ImageResolution) == "" {
		cfg.ImageResolution = DefaultImageResolution
	}
	return cfg, nil
}

// PromptCacheEnabled returns whether prompt caching is enabled in cfg.
func (c ModelConfig) PromptCacheEnabled() bool {
	if c.PromptCache == nil {
		return DefaultPromptCache
	}
	return *c.PromptCache
}

// DetectProtocol deterministically maps a model identifier to its wire protocol.
// Unknown model names fail fast with ordo.ErrInvalidConfig rather than silently guessing.
func DetectProtocol(modelName string) (Protocol, error) {
	lower := strings.ToLower(strings.TrimSpace(modelName))
	if lower == "" {
		return "", fmt.Errorf("%w: empty model name", ordo.ErrInvalidConfig)
	}
	// Image models are checked first because their names also carry vendor prefixes.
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
	return "", fmt.Errorf("%w: cannot detect protocol for model %q (use connector.WithProtocol to specify explicitly)", ordo.ErrInvalidConfig, modelName)
}

// StripVendorPrefix removes a leading "<vendor>/" prefix when calling a vendor's direct API.
func StripVendorPrefix(modelName, vendor string) string {
	trimmed := strings.TrimSpace(modelName)
	prefix := strings.ToLower(vendor) + "/"
	if strings.HasPrefix(strings.ToLower(trimmed), prefix) {
		return trimmed[len(prefix):]
	}
	return trimmed
}
