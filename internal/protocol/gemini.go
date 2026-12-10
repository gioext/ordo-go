package protocol

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/gioext/ordo-go"
	"github.com/gioext/ordo-go/connector"
)

// BuildGeminiRequest converts a provider-neutral ModelRequest into Google Gemini GenerateContent JSON.
func BuildGeminiRequest(req ordo.ModelRequest, cfg connector.ModelConfig) (map[string]any, error) {
	parts := make([]map[string]any, 0, 1+len(req.Images))
	if len(req.Input) > 0 {
		parts = append(parts, map[string]any{"text": string(req.Input)})
	}
	for _, img := range req.Images {
		mime := strings.TrimSpace(img.MIMEType)
		if mime == "" {
			mime = "image/png"
		}
		parts = append(parts, map[string]any{
			"inlineData": map[string]any{
				"mimeType": mime,
				"data":     base64.StdEncoding.EncodeToString(img.Data),
			},
		})
	}

	thinking := strings.ToUpper(string(resolveThinking(req.Thinking, cfg.Thinking)))
	genCfg := map[string]any{
		"thinkingConfig": map[string]any{
			"thinkingLevel": thinking,
		},
		"maxOutputTokens":  cfg.MaxOutputTokens,
		"responseMimeType": "application/json",
	}

	if len(req.OutputSchema) > 0 {
		var schemaDoc any
		if err := json.Unmarshal(req.OutputSchema, &schemaDoc); err != nil {
			return nil, ordo.Fatal(fmt.Errorf("unmarshal gemini output_schema: %w", err))
		}
		genCfg["responseJsonSchema"] = schemaDoc
	}

	sysParts := []map[string]any{{"text": req.SystemPrompt}}
	body := map[string]any{
		"systemInstruction": map[string]any{"parts": sysParts},
		"contents":          []map[string]any{{"role": "user", "parts": parts}},
		"generationConfig":  genCfg,
	}

	if req.WebSearch || cfg.WebSearch {
		body["tools"] = []map[string]any{
			{"google_search": map[string]any{}},
			{"url_context": map[string]any{}},
		}
		sysParts = append(sysParts, map[string]any{
			"text": "Use the web tools to verify the source material before returning the requested result.",
		})
		body["systemInstruction"] = map[string]any{"parts": sysParts}
	}

	return body, nil
}

// ParseGeminiResponse extracts structured JSON, grounding citations, and TokenUsage from a Gemini response.
func ParseGeminiResponse(raw []byte, model string, requestID string, webSearch bool) (ordo.ModelResponse, error) {
	var parsed struct {
		Candidates []struct {
			FinishReason string `json:"finishReason"`
			Content      struct {
				Parts []struct {
					Text    string `json:"text"`
					Thought bool   `json:"thought"`
				} `json:"parts"`
			} `json:"content"`
			GroundingMetadata struct {
				WebSearchQueries []string `json:"webSearchQueries"`
				GroundingChunks  []struct {
					Web struct {
						URI string `json:"uri"`
					} `json:"web"`
				} `json:"groundingChunks"`
			} `json:"groundingMetadata"`
			URLContextMetadata struct {
				URLMetadata []struct {
					RetrievedURL       string `json:"retrievedUrl"`
					URLRetrievalStatus string `json:"urlRetrievalStatus"`
				} `json:"urlMetadata"`
			} `json:"urlContextMetadata"`
		} `json:"candidates"`
		UsageMetadata struct {
			PromptTokenCount        int64 `json:"promptTokenCount"`
			CandidatesTokenCount    int64 `json:"candidatesTokenCount"`
			ThoughtsTokenCount      int64 `json:"thoughtsTokenCount"`
			CachedContentTokenCount int64 `json:"cachedContentTokenCount"`
		} `json:"usageMetadata"`
	}

	if err := json.Unmarshal(raw, &parsed); err != nil {
		return ordo.ModelResponse{}, fmt.Errorf("decode gemini response: %w", err)
	}
	if len(parsed.Candidates) != 1 {
		return ordo.ModelResponse{}, fmt.Errorf("expected 1 gemini candidate, got %d", len(parsed.Candidates))
	}
	cand := parsed.Candidates[0]
	if cand.FinishReason != "STOP" {
		return ordo.ModelResponse{}, fmt.Errorf("gemini generation stopped: %s", cand.FinishReason)
	}

	if webSearch {
		searched := false
		for _, q := range cand.GroundingMetadata.WebSearchQueries {
			if strings.TrimSpace(q) != "" {
				searched = true
				break
			}
		}
		retrieved := false
		for _, m := range cand.URLContextMetadata.URLMetadata {
			if m.URLRetrievalStatus == "URL_RETRIEVAL_STATUS_SUCCESS" {
				retrieved = true
				break
			}
		}
		if !searched && !retrieved {
			return ordo.ModelResponse{}, fmt.Errorf("gemini web_search requested but no grounding evidence returned")
		}
	}

	var sb strings.Builder
	for _, p := range cand.Content.Parts {
		if !p.Thought {
			sb.WriteString(p.Text)
		}
	}
	text := sb.String()
	outJSON, err := ParseJSONOutput(text)
	if err != nil {
		return ordo.ModelResponse{}, err
	}

	urlSet := make(map[string]struct{})
	for _, ch := range cand.GroundingMetadata.GroundingChunks {
		if u := strings.TrimSpace(ch.Web.URI); u != "" {
			urlSet[u] = struct{}{}
		}
	}
	for _, m := range cand.URLContextMetadata.URLMetadata {
		if m.URLRetrievalStatus == "URL_RETRIEVAL_STATUS_SUCCESS" {
			if u := strings.TrimSpace(m.RetrievedURL); u != "" {
				urlSet[u] = struct{}{}
			}
		}
	}
	citations := make([]string, 0, len(urlSet))
	for u := range urlSet {
		citations = append(citations, u)
	}
	sort.Strings(citations)

	return ordo.ModelResponse{
		Output:    outJSON,
		RawText:   text,
		Citations: citations,
		ModelName: model,
		RequestID: requestID,
		Usage: ordo.TokenUsage{
			InputTokens:     parsed.UsageMetadata.PromptTokenCount,
			OutputTokens:    parsed.UsageMetadata.CandidatesTokenCount,
			ThoughtTokens:   parsed.UsageMetadata.ThoughtsTokenCount,
			CacheReadTokens: parsed.UsageMetadata.CachedContentTokenCount,
		},
	}, nil
}
