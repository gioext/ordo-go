package cloudflare

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/gioext/ordo-go"
)

func buildGPTRequest(req ordo.ModelRequest, cfg modelConfig) (map[string]any, error) {
	content := make([]map[string]any, 0, 1+len(req.Images))
	if len(req.Input) > 0 {
		content = append(content, map[string]any{
			"type": "input_text",
			"text": string(req.Input),
		})
	}
	for _, img := range req.Images {
		content = append(content, map[string]any{
			"type":      "input_image",
			"image_url": dataURI(img),
		})
	}

	body := map[string]any{
		"instructions":      req.SystemPrompt,
		"input":             []map[string]any{{"role": "user", "content": content}},
		"reasoning":         map[string]any{"effort": string(cfg.thinking)},
		"max_output_tokens": cfg.maxOutputTokens,
	}

	if len(req.OutputSchema) > 0 {
		var schemaDoc any
		if err := json.Unmarshal(req.OutputSchema, &schemaDoc); err != nil {
			return nil, ordo.Fatal(fmt.Errorf("unmarshal gpt output_schema: %w", err))
		}
		body["text"] = map[string]any{
			"format": map[string]any{
				"type":   "json_schema",
				"name":   "result",
				"strict": true,
				"schema": schemaDoc,
			},
		}
	}

	if req.WebSearch || cfg.webSearch {
		body["tools"] = []map[string]any{{"type": "web_search"}}
		body["tool_choice"] = "required"
	}

	return body, nil
}

func parseGPTResponse(raw []byte, model, requestID string, webSearch bool) (ordo.ModelResponse, error) {
	var parsed struct {
		Status            string          `json:"status"`
		IncompleteDetails json.RawMessage `json:"incomplete_details"`
		Error             json.RawMessage `json:"error"`
		Output            []struct {
			Type   string `json:"type"`
			Status string `json:"status"`
			Action struct {
				Type string `json:"type"`
			} `json:"action"`
			Content []struct {
				Type        string `json:"type"`
				Text        string `json:"text"`
				Refusal     string `json:"refusal"`
				Annotations []struct {
					URL string `json:"url"`
				} `json:"annotations"`
			} `json:"content"`
		} `json:"output"`
		Usage struct {
			InputTokens        int64 `json:"input_tokens"`
			OutputTokens       int64 `json:"output_tokens"`
			InputTokensDetails struct {
				CachedTokens int64 `json:"cached_tokens"`
			} `json:"input_tokens_details"`
			OutputTokensDetails struct {
				ReasoningTokens int64 `json:"reasoning_tokens"`
			} `json:"output_tokens_details"`
		} `json:"usage"`
	}

	if err := json.Unmarshal(raw, &parsed); err != nil {
		return ordo.ModelResponse{}, fmt.Errorf("decode gpt response: %w", err)
	}
	if parsed.Status != "completed" {
		return ordo.ModelResponse{}, fmt.Errorf("gpt generation incomplete: status=%s details=%s error=%s", parsed.Status, string(parsed.IncompleteDetails), string(parsed.Error))
	}

	var (
		textBuilder strings.Builder
		urlSet      = make(map[string]struct{})
		searched    bool
	)
	for _, item := range parsed.Output {
		if item.Type == "web_search_call" && item.Status == "completed" {
			switch item.Action.Type {
			case "search", "open_page", "find_in_page", "":
				searched = true
			}
		}
		if item.Type != "message" {
			continue
		}
		for _, part := range item.Content {
			if part.Type == "refusal" {
				return ordo.ModelResponse{}, fmt.Errorf("gpt refused generation: %s", part.Refusal)
			}
			if part.Type == "output_text" {
				textBuilder.WriteString(part.Text)
				for _, ann := range part.Annotations {
					if u := strings.TrimSpace(ann.URL); u != "" {
						urlSet[u] = struct{}{}
					}
				}
			}
		}
	}

	if webSearch && !searched {
		return ordo.ModelResponse{}, fmt.Errorf("gpt web_search was requested but no completed search call was returned")
	}

	text := textBuilder.String()
	usage := ordo.TokenUsage{
		InputTokens:     parsed.Usage.InputTokens,
		OutputTokens:    parsed.Usage.OutputTokens,
		ThoughtTokens:   parsed.Usage.OutputTokensDetails.ReasoningTokens,
		CacheReadTokens: parsed.Usage.InputTokensDetails.CachedTokens,
	}
	outJSON, err := parseJSONOutput(text)
	if err != nil {
		return ordo.ModelResponse{RawText: text, ModelName: model, RequestID: requestID, Usage: usage}, err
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
		Usage:     usage,
	}, nil
}
