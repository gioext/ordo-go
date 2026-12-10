package connector_test

import (
	"errors"
	"testing"

	"github.com/gioext/ordo-go"
	"github.com/gioext/ordo-go/connector"
)

func TestDetectProtocolAndStripPrefix(t *testing.T) {
	cases := []struct {
		model string
		want  connector.Protocol
	}{
		{"openai/gpt-6-luna", connector.ProtocolGPT},
		{"gpt-6-luna", connector.ProtocolGPT},
		{"o3-mini", connector.ProtocolGPT},
		{"openai/gpt-image-2.6-sunburst", connector.ProtocolGPTImage},
		{"gpt-image-1", connector.ProtocolGPTImage},
		{"anthropic/claude-sonnet-5.5", connector.ProtocolClaude},
		{"claude-sonnet-5.5", connector.ProtocolClaude},
		{"google/gemini-4-neon", connector.ProtocolGemini},
		{"gemini-4-neon", connector.ProtocolGemini},
		{"google/nano-banana-3", connector.ProtocolNanoBanana},
		{"nano-banana-3", connector.ProtocolNanoBanana},
	}

	for _, tc := range cases {
		got, err := connector.DetectProtocol(tc.model)
		if err != nil {
			t.Fatalf("DetectProtocol(%q): %v", tc.model, err)
		}
		if got != tc.want {
			t.Fatalf("DetectProtocol(%q) = %q, want %q", tc.model, got, tc.want)
		}
	}

	if _, err := connector.DetectProtocol("unknown/model-x"); !errors.Is(err, ordo.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for unknown model, got %v", err)
	}

	for _, model := range []string{"openai/gpt-6-luna", "anthropic/claude-sonnet-5.5", "google/gemini-4-neon"} {
		defCfg, err := connector.ResolveModelConfig(model, nil)
		if err != nil {
			t.Fatalf("ResolveModelConfig(%q): %v", model, err)
		}
		if defCfg.MaxOutputTokens != 128000 || defCfg.Thinking != ordo.ThinkingHigh {
			t.Fatalf("ResolveModelConfig(%q) defaults: tokens=%d thinking=%q", model, defCfg.MaxOutputTokens, defCfg.Thinking)
		}
	}

	cfg, err := connector.ResolveModelConfig("custom-model", []connector.ModelOption{
		connector.WithProtocol(connector.ProtocolGPT),
		connector.WithMaxOutputTokens(4096),
		connector.WithThinking(ordo.ThinkingLow),
	})
	if err != nil {
		t.Fatalf("ResolveModelConfig with explicit protocol: %v", err)
	}
	if cfg.Protocol != connector.ProtocolGPT || cfg.MaxOutputTokens != 4096 || cfg.Thinking != ordo.ThinkingLow {
		t.Fatalf("unexpected resolved config: %+v", cfg)
	}

	if got := connector.StripVendorPrefix("openai/gpt-6-luna", "openai"); got != "gpt-6-luna" {
		t.Fatalf("StripVendorPrefix = %q", got)
	}
	if got := connector.StripVendorPrefix("gpt-6-luna", "openai"); got != "gpt-6-luna" {
		t.Fatalf("StripVendorPrefix unchanged = %q", got)
	}
}
