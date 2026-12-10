package cloudflare_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"image"
	"image/color"
	"image/png"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gioext/ordo-go"
	"github.com/gioext/ordo-go/connector"
	"github.com/gioext/ordo-go/connector/cloudflare"
)

func samplePNG(t *testing.T, w, h int) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	for y := range h {
		for x := range w {
			img.SetRGBA(x, y, color.RGBA{R: 20, G: 120, B: 220, A: 255})
		}
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatalf("encode png: %v", err)
	}
	return buf.Bytes()
}

func TestCloudflareProvider_AllFiveProtocolsAndErrorClassification(t *testing.T) {
	pngBytes := samplePNG(t, 150, 90) // non-16:9 ratio to verify automatic edge padding
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/generated.png" {
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(pngBytes)
			return
		}
		if r.Header.Get("Authorization") != "Bearer test-token" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"success":false,"errors":[{"message":"bad token"}]}`))
			return
		}
		if r.Header.Get("cf-aig-request-timeout") == "" {
			t.Errorf("missing cf-aig-request-timeout header")
		}

		var body struct {
			Model string         `json:"model"`
			Input map[string]any `json:"input"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		w.Header().Set("cf-aig-log-id", "log-123")
		w.Header().Set("Content-Type", "application/json")

		switch body.Model {
		case "openai/gpt-6-luna":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"success": true,
				"result": map[string]any{
					"status": "completed",
					"output": []any{
						map[string]any{
							"type": "message",
							"content": []any{
								map[string]any{
									"type": "output_text",
									"text": `{"ok":true}`,
									"annotations": []any{
										map[string]any{"url": "https://example.com/a"},
									},
								},
							},
						},
					},
					"usage": map[string]any{"input_tokens": 11, "output_tokens": 7},
				},
			})
		case "anthropic/claude-sonnet-5.5":
			// Wrap inside async Completed envelope to test unwrapping.
			_ = json.NewEncoder(w).Encode(map[string]any{
				"success": true,
				"result": map[string]any{
					"state": "Completed",
					"result": map[string]any{
						"stop_reason": "end_turn",
						"content":     []any{map[string]any{"type": "text", "text": `{"claude":true}`}},
						"usage":       map[string]any{"input_tokens": 20, "output_tokens": 9, "cache_read_input_tokens": 15},
					},
				},
			})
		case "google/gemini-4-neon":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"success": true,
				"result": map[string]any{
					"candidates": []any{
						map[string]any{
							"finishReason": "STOP",
							"content": map[string]any{
								"parts": []any{
									map[string]any{"text": "hidden thought", "thought": true},
									map[string]any{"text": `{"gemini":true}`},
								},
							},
						},
					},
					"usageMetadata": map[string]any{"promptTokenCount": 30, "candidatesTokenCount": 8, "thoughtsTokenCount": 5},
				},
			})
		case "openai/gpt-image-2.6-sunburst", "google/nano-banana-3":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"success": true,
				"result":  map[string]any{"image": srv.URL + "/generated.png"},
			})
		case "openai/gpt-504":
			w.WriteHeader(http.StatusGatewayTimeout)
			_, _ = w.Write([]byte(`{"success":false,"errors":[{"code":7009,"message":"timeout"}]}`))
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	cf, err := cloudflare.New("acc-1", "test-token", cloudflare.WithBaseURL(srv.URL), cloudflare.WithTimeout(30*time.Second))
	if err != nil {
		t.Fatalf("cloudflare.New: %v", err)
	}

	req := ordo.ModelRequest{
		Role:         ordo.RoleWorker,
		SystemPrompt: "System rules",
		Input:        json.RawMessage(`{"x":1}`),
		OutputSchema: json.RawMessage(`{"type":"object","properties":{"ok":{"type":"boolean"}},"required":["ok"]}`),
	}

	// 1. GPT
	gptConn, err := cf.Model("openai/gpt-6-luna")
	if err != nil {
		t.Fatalf("cf.Model gpt: %v", err)
	}
	res, err := gptConn.Call(context.Background(), req)
	if err != nil || string(res.Output) != `{"ok":true}` || res.RequestID != "log-123" || len(res.Citations) != 1 {
		t.Fatalf("unexpected gpt response: resp=%+v err=%v", res, err)
	}

	// 2. Claude (nested Completed envelope + cache usage)
	claudeConn, err := cf.Model("anthropic/claude-sonnet-5.5")
	if err != nil {
		t.Fatalf("cf.Model claude: %v", err)
	}
	res, err = claudeConn.Call(context.Background(), req)
	if err != nil || string(res.Output) != `{"claude":true}` || res.Usage.CacheReadTokens != 15 {
		t.Fatalf("unexpected claude response: resp=%+v err=%v", res, err)
	}

	// 3. Gemini (thought parts filtered)
	geminiConn, err := cf.Model("google/gemini-4-neon")
	if err != nil {
		t.Fatalf("cf.Model gemini: %v", err)
	}
	res, err = geminiConn.Call(context.Background(), req)
	if err != nil || string(res.Output) != `{"gemini":true}` || res.Usage.ThoughtTokens != 5 {
		t.Fatalf("unexpected gemini response: resp=%+v err=%v", res, err)
	}

	// 4. GPT Images & 5. NanoBanana3 (PNG padded to exact 16:9)
	for _, model := range []string{"openai/gpt-image-2.6-sunburst", "google/nano-banana-3"} {
		imgConn, err := cf.Model(model, connector.WithAspectRatio(ordo.AspectRatio16x9))
		if err != nil {
			t.Fatalf("cf.Model(%s): %v", model, err)
		}
		res, err := imgConn.Call(context.Background(), ordo.ModelRequest{
			Role:         ordo.RoleWorker,
			SystemPrompt: "Draw a clean diagram.",
		})
		if err != nil {
			t.Fatalf("%s Call: %v", model, err)
		}
		if len(res.Images) != 1 {
			t.Fatalf("%s expected 1 image, got %d", model, len(res.Images))
		}
		cfg, err := png.DecodeConfig(bytes.NewReader(res.Images[0].Data))
		if err != nil || cfg.Width*9 != cfg.Height*16 {
			t.Fatalf("%s expected 16:9 PNG, got %dx%d err=%v", model, cfg.Width, cfg.Height, err)
		}
	}

	// 6. HTTP 504 -> non-fatal item error
	timeoutConn, _ := cf.Model("openai/gpt-504")
	if _, err := timeoutConn.Call(context.Background(), req); err == nil || ordo.IsFatal(err) {
		t.Fatalf("expected non-fatal error for 504, got %v (fatal=%v)", err, ordo.IsFatal(err))
	}

	// 7. HTTP 401 -> Fatal infrastructure error
	badCF, _ := cloudflare.New("acc-1", "wrong-token", cloudflare.WithBaseURL(srv.URL))
	badConn, _ := badCF.Model("openai/gpt-6-luna")
	if _, err := badConn.Call(context.Background(), req); err == nil || !ordo.IsFatal(err) {
		t.Fatalf("expected fatal error for 401, got %v (fatal=%v)", err, ordo.IsFatal(err))
	}

	// Verify ctx deadline propagates into cf-aig-request-timeout even when client has no fixed timeout.
	noTimeoutCF, err := cloudflare.New("acc-1", "test-token", cloudflare.WithBaseURL(srv.URL))
	if err != nil {
		t.Fatalf("cloudflare.New without timeout: %v", err)
	}
	ctxConn, _ := noTimeoutCF.Model("openai/gpt-6-luna")
	dCtx, dCancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer dCancel()
	if _, err := ctxConn.Call(dCtx, req); err != nil {
		t.Fatalf("ctx deadline call failed: %v", err)
	}

	// 8. Missing credentials fail fast
	if _, err := cloudflare.New("", "tok"); !errors.Is(err, ordo.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for empty accountID, got %v", err)
	}
}
