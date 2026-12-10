package cloudflare

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/gioext/ordo-go"
)

func buildClaudeRequest(req ordo.ModelRequest, cfg modelConfig) (map[string]any, error) {
	if req.WebSearch || cfg.webSearch {
		return nil, ordo.Fatal(fmt.Errorf("%w: web_search is not supported by claude connector", ordo.ErrInvalidConfig))
	}

	content := make([]map[string]any, 0, 1+len(req.Images))
	if len(req.Input) > 0 {
		content = append(content, map[string]any{
			"type": "text",
			"text": string(req.Input),
		})
	}
	for _, img := range req.Images {
		mime := strings.TrimSpace(img.MIMEType)
		if mime == "" {
			mime = "image/png"
		}
		content = append(content, map[string]any{
			"type": "image",
			"source": map[string]any{
				"type":       "base64",
				"media_type": mime,
				"data":       base64.StdEncoding.EncodeToString(img.Data),
			},
		})
	}

	outputCfg := map[string]any{
		"effort": string(cfg.thinking),
	}

	if len(req.OutputSchema) > 0 {
		var schemaDoc map[string]any
		if err := json.Unmarshal(req.OutputSchema, &schemaDoc); err != nil {
			return nil, ordo.Fatal(fmt.Errorf("unmarshal claude output_schema: %w", err))
		}
		outputCfg["format"] = map[string]any{
			"type":   "json_schema",
			"schema": claudeWireSchema(schemaDoc),
		}
	}

	var systemField any
	if cfg.promptCacheEnabled() {
		systemField = []map[string]any{
			{
				"type":          "text",
				"text":          req.SystemPrompt,
				"cache_control": map[string]any{"type": "ephemeral"},
			},
		}
	} else {
		systemField = req.SystemPrompt
	}

	return map[string]any{
		"system":        systemField,
		"messages":      []map[string]any{{"role": "user", "content": content}},
		"max_tokens":    cfg.maxOutputTokens,
		"thinking":      map[string]any{"type": "adaptive"},
		"output_config": outputCfg,
	}, nil
}

func parseClaudeResponse(raw []byte, model, requestID string) (ordo.ModelResponse, error) {
	var parsed struct {
		StopReason string `json:"stop_reason"`
		Content    []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
		Usage struct {
			InputTokens              int64 `json:"input_tokens"`
			OutputTokens             int64 `json:"output_tokens"`
			CacheReadInputTokens     int64 `json:"cache_read_input_tokens"`
			CacheCreationInputTokens int64 `json:"cache_creation_input_tokens"`
		} `json:"usage"`
	}

	if err := json.Unmarshal(raw, &parsed); err != nil {
		return ordo.ModelResponse{}, fmt.Errorf("decode claude response: %w", err)
	}
	if parsed.StopReason != "end_turn" {
		return ordo.ModelResponse{}, fmt.Errorf("claude generation stopped unexpectedly: %s", parsed.StopReason)
	}

	var sb strings.Builder
	for _, part := range parsed.Content {
		if part.Type == "text" {
			sb.WriteString(part.Text)
		}
	}
	text := sb.String()
	usage := ordo.TokenUsage{
		InputTokens:      parsed.Usage.InputTokens,
		OutputTokens:     parsed.Usage.OutputTokens,
		CacheReadTokens:  parsed.Usage.CacheReadInputTokens,
		CacheWriteTokens: parsed.Usage.CacheCreationInputTokens,
	}
	outJSON, err := parseJSONOutput(text)
	if err != nil {
		return ordo.ModelResponse{RawText: text, ModelName: model, RequestID: requestID, Usage: usage}, err
	}

	return ordo.ModelResponse{
		Output:    outJSON,
		RawText:   text,
		ModelName: model,
		RequestID: requestID,
		Usage:     usage,
	}, nil
}

var claudeUnsupportedBounds = []string{
	"minimum",
	"maximum",
	"exclusiveMinimum",
	"exclusiveMaximum",
	"multipleOf",
	"minLength",
	"maxLength",
	"maxItems",
}

var claudeSupportedFormats = map[string]bool{
	"date-time": true, "time": true, "date": true, "duration": true,
	"email": true, "hostname": true, "uri": true, "ipv4": true, "ipv6": true, "uuid": true,
}

func claudeWireSchema(src map[string]any) map[string]any {
	b, err := json.Marshal(src)
	if err != nil {
		return src
	}
	var cloned map[string]any
	if err := json.Unmarshal(b, &cloned); err != nil {
		return src
	}
	rewriteClaudeNode(cloned)
	return cloned
}

func rewriteClaudeNode(node map[string]any) {
	restrictions := make(map[string]any)
	for _, key := range claudeUnsupportedBounds {
		if v, ok := node[key]; ok {
			restrictions[key] = v
			delete(node, key)
		}
	}
	if v, ok := node["minItems"]; ok {
		if n, isNum := v.(float64); isNum && n > 1 {
			restrictions["minItems"] = v
			delete(node, "minItems")
		}
	}
	if v, ok := node["format"].(string); ok && !claudeSupportedFormats[v] {
		restrictions["format"] = v
		delete(node, "format")
	}
	if len(restrictions) > 0 {
		desc, _ := node["description"].(string)
		if rb, err := json.Marshal(restrictions); err == nil {
			node["description"] = strings.TrimSpace(desc + " Required constraints: " + string(rb))
		}
	}

	for _, mapKey := range []string{"properties", "$defs", "definitions", "patternProperties", "dependentSchemas"} {
		if children, ok := node[mapKey].(map[string]any); ok {
			for _, child := range children {
				if cm, ok := child.(map[string]any); ok {
					rewriteClaudeNode(cm)
				}
			}
		}
	}
	for _, subKey := range []string{"items", "additionalProperties", "contains", "propertyNames", "not", "if", "then", "else"} {
		if cm, ok := node[subKey].(map[string]any); ok {
			rewriteClaudeNode(cm)
		}
	}
	for _, arrKey := range []string{"allOf", "anyOf", "oneOf", "prefixItems"} {
		if arr, ok := node[arrKey].([]any); ok {
			for _, elem := range arr {
				if cm, ok := elem.(map[string]any); ok {
					rewriteClaudeNode(cm)
				}
			}
		}
	}
}
