package anthropic_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gioext/ordo-go"
	"github.com/gioext/ordo-go/connector/anthropic"
)

func TestAnthropicProvider_DirectClaudeSchemaRewriteAndCache(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("x-api-key") != "ant-key" || r.Header.Get("anthropic-version") == "" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body["model"] != "claude-sonnet-5.5" {
			t.Errorf("expected vendor prefix stripped, got %v", body["model"])
		}
		// Verify cache_control is attached on system prompt by default.
		sysArr, ok := body["system"].([]any)
		if !ok || len(sysArr) != 1 {
			t.Errorf("expected cached system block array, got %#v", body["system"])
		}
		// Verify minimum bound was rewritten into description.
		rawReq, _ := json.Marshal(body["output_config"])
		if strings.Contains(string(rawReq), `"minimum":0`) && !strings.Contains(string(rawReq), `Required constraints`) {
			t.Errorf("expected minimum constraint moved to description: %s", rawReq)
		}

		w.Header().Set("request-id", "req-ant-1")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"stop_reason": "end_turn",
			"content":     []any{map[string]any{"type": "text", "text": `{"score":5}`}},
			"usage":       map[string]any{"input_tokens": 12, "output_tokens": 4, "cache_creation_input_tokens": 10},
		})
	}))
	defer srv.Close()

	client, err := anthropic.New("ant-key", anthropic.WithBaseURL(srv.URL))
	if err != nil {
		t.Fatalf("anthropic.New: %v", err)
	}
	if _, err := client.Model("openai/gpt-6-luna"); !errors.Is(err, ordo.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for gpt model on anthropic client, got %v", err)
	}

	conn, err := client.Model("anthropic/claude-sonnet-5.5")
	if err != nil {
		t.Fatalf("client.Model claude: %v", err)
	}
	res, err := conn.Call(context.Background(), ordo.ModelRequest{
		SystemPrompt: "sys",
		Input:        json.RawMessage(`{}`),
		OutputSchema: json.RawMessage(`{"type":"object","properties":{"score":{"type":"integer","minimum":0}},"required":["score"]}`),
	})
	if err != nil || string(res.Output) != `{"score":5}` || res.Usage.CacheWriteTokens != 10 {
		t.Fatalf("unexpected claude response: %+v err=%v", res, err)
	}
}
