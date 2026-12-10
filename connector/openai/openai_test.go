package openai_test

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
	"github.com/gioext/ordo-go/connector/openai"
)

func TestOpenAIProvider_DirectGPTAndGPTImage(t *testing.T) {
	var pngBuf bytes.Buffer
	_ = png.Encode(&pngBuf, image.NewRGBA(image.Rect(0, 0, 16, 9)))

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer sk-test" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("x-request-id", "req-oai-1")
		switch r.URL.Path {
		case "/responses":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body["model"] != "gpt-6-luna" {
				t.Errorf("expected vendor prefix stripped to gpt-6-luna, got %v", body["model"])
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status": "completed",
				"output": []any{
					map[string]any{"type": "web_search_call", "status": "completed", "action": map[string]any{"type": "search"}},
					map[string]any{
						"type": "message",
						"content": []any{
							map[string]any{"type": "output_text", "text": `{"answer":"ok"}`},
						},
					},
				},
				"usage": map[string]any{"input_tokens": 5, "output_tokens": 3},
			})
		case "/images/generations":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": []any{map[string]any{"b64_json": base64.StdEncoding.EncodeToString(pngBuf.Bytes())}},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client, err := openai.New("sk-test", openai.WithBaseURL(srv.URL))
	if err != nil {
		t.Fatalf("openai.New: %v", err)
	}

	// Rejects non-OpenAI model names cleanly.
	if _, err := client.Model("anthropic/claude-sonnet-5.5"); !errors.Is(err, ordo.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for claude model on openai client, got %v", err)
	}

	gptConn, err := client.Model("openai/gpt-6-luna")
	if err != nil {
		t.Fatalf("client.Model gpt: %v", err)
	}
	res, err := gptConn.Call(context.Background(), ordo.ModelRequest{
		SystemPrompt: "sys",
		Input:        json.RawMessage(`{}`),
		WebSearch:    true,
	})
	if err != nil || string(res.Output) != `{"answer":"ok"}` || res.RequestID != "req-oai-1" {
		t.Fatalf("unexpected openai gpt response: %+v err=%v", res, err)
	}

	imgConn, err := client.Model("openai/gpt-image-2.6-sunburst")
	if err != nil {
		t.Fatalf("client.Model gpt-image: %v", err)
	}
	res, err = imgConn.Call(context.Background(), ordo.ModelRequest{SystemPrompt: "draw"})
	if err != nil || len(res.Images) != 1 {
		t.Fatalf("unexpected openai image response: %+v err=%v", res, err)
	}
}
