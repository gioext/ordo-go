package google_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"image"
	"image/png"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gioext/ordo-go"
	"github.com/gioext/ordo-go/connector/google"
)

func TestGoogleProvider_DirectGeminiAndNanoBanana(t *testing.T) {
	var pngBuf bytes.Buffer
	_ = png.Encode(&pngBuf, image.NewRGBA(image.Rect(0, 0, 16, 9)))

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("x-goog-api-key") != "goog-key" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		switch r.URL.Path {
		case "/models/gemini-4-neon:generateContent":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"candidates": []any{
					map[string]any{
						"finishReason": "STOP",
						"content":      map[string]any{"parts": []any{map[string]any{"text": `{"ok":true}`}}},
						"groundingMetadata": map[string]any{
							"webSearchQueries": []string{"best pillow"},
							"groundingChunks":  []any{map[string]any{"web": map[string]any{"uri": "https://example.org/p"}}},
						},
					},
				},
				"usageMetadata": map[string]any{"promptTokenCount": 14, "candidatesTokenCount": 6, "thoughtsTokenCount": 2},
			})
		case "/models/nano-banana-3:generateContent":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"candidates": []any{
					map[string]any{
						"finishReason": "STOP",
						"content": map[string]any{
							"parts": []any{
								map[string]any{
									"inlineData": map[string]any{
										"mimeType": "image/png",
										"data":     base64.StdEncoding.EncodeToString(pngBuf.Bytes()),
									},
								},
							},
						},
					},
				},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client, err := google.New("goog-key", google.WithBaseURL(srv.URL))
	if err != nil {
		t.Fatalf("google.New: %v", err)
	}
	if _, err := client.Model("openai/gpt-6-luna"); !errors.Is(err, ordo.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for gpt model on google client, got %v", err)
	}

	gemConn, err := client.Model("google/gemini-4-neon")
	if err != nil {
		t.Fatalf("client.Model gemini: %v", err)
	}
	res, err := gemConn.Call(context.Background(), ordo.ModelRequest{
		SystemPrompt: "sys",
		Input:        json.RawMessage(`{}`),
		WebSearch:    true,
	})
	if err != nil || string(res.Output) != `{"ok":true}` || len(res.Citations) != 1 || res.Usage.ThoughtTokens != 2 {
		t.Fatalf("unexpected gemini response: %+v err=%v", res, err)
	}

	imgConn, err := client.Model("google/nano-banana-3")
	if err != nil {
		t.Fatalf("client.Model nano-banana: %v", err)
	}
	res, err = imgConn.Call(context.Background(), ordo.ModelRequest{SystemPrompt: "draw"})
	if err != nil || len(res.Images) != 1 {
		t.Fatalf("unexpected nano-banana response: %+v err=%v", res, err)
	}
}
