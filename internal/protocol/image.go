package protocol

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"image"
	"image/draw"
	"image/png"
	"strings"

	"github.com/gioext/ordo-go"
	"github.com/gioext/ordo-go/connector"
)

func resolveAspectRatio(req ordo.AspectRatio, cfg ordo.AspectRatio) ordo.AspectRatio {
	if req != ordo.AspectRatioDefault {
		return req
	}
	if cfg != ordo.AspectRatioDefault {
		return cfg
	}
	return ordo.AspectRatio16x9
}

func aspectDimensions(ratio ordo.AspectRatio) (size string, ratioStr string, rx, ry int) {
	switch ratio {
	case ordo.AspectRatio2x3:
		return "1024x1536", "2:3", 2, 3
	case ordo.AspectRatio1x1:
		return "1024x1024", "1:1", 1, 1
	default:
		return "1536x864", "16:9", 16, 9
	}
}

func buildImagePrompt(req ordo.ModelRequest) string {
	var sb strings.Builder
	sb.WriteString(strings.TrimSpace(req.SystemPrompt))
	if len(req.Input) > 0 {
		if sb.Len() > 0 {
			sb.WriteByte('\n')
		}
		sb.Write(req.Input)
	}
	return sb.String()
}

// BuildCloudflareImageRequest constructs the Cloudflare AI Gateway /ai/run payload for
// GPT Images or Gemini NanoBanana3.
func BuildCloudflareImageRequest(proto connector.Protocol, req ordo.ModelRequest, cfg connector.ModelConfig) (map[string]any, ordo.AspectRatio, error) {
	if req.WebSearch || cfg.WebSearch {
		return nil, "", ordo.Fatal(fmt.Errorf("%w: image generation does not support web_search", ordo.ErrInvalidConfig))
	}
	ratio := resolveAspectRatio(req.AspectRatio, cfg.AspectRatio)
	size, ratioStr, _, _ := aspectDimensions(ratio)
	prompt := buildImagePrompt(req)

	refs := make([]string, len(req.Images))
	for i, img := range req.Images {
		refs[i] = dataURI(img)
	}

	switch proto {
	case connector.ProtocolGPTImage:
		body := map[string]any{
			"prompt":        prompt,
			"size":          size,
			"quality":       cfg.ImageQuality,
			"output_format": "png",
		}
		if len(refs) > 0 {
			body["images"] = refs
		}
		return body, ratio, nil

	case connector.ProtocolNanoBanana:
		thinking := string(resolveThinking(req.Thinking, cfg.Thinking))
		body := map[string]any{
			"prompt":         prompt,
			"aspect_ratio":   ratioStr,
			"resolution":     cfg.ImageResolution,
			"thinking_level": thinking,
			"output_format":  "png",
		}
		if len(refs) > 0 {
			body["image_input"] = refs
		}
		return body, ratio, nil

	default:
		return nil, "", ordo.Fatal(fmt.Errorf("%w: unsupported image protocol %q", ordo.ErrInvalidConfig, proto))
	}
}

// BuildOpenAIDirectImageRequest builds an OpenAI Direct /v1/images/generations JSON payload.
func BuildOpenAIDirectImageRequest(model string, req ordo.ModelRequest, cfg connector.ModelConfig) (map[string]any, ordo.AspectRatio, error) {
	if req.WebSearch || cfg.WebSearch {
		return nil, "", ordo.Fatal(fmt.Errorf("%w: image generation does not support web_search", ordo.ErrInvalidConfig))
	}
	ratio := resolveAspectRatio(req.AspectRatio, cfg.AspectRatio)
	size, _, _, _ := aspectDimensions(ratio)
	body := map[string]any{
		"model":         model,
		"prompt":        buildImagePrompt(req),
		"size":          size,
		"quality":       cfg.ImageQuality,
		"output_format": "png",
	}
	if len(req.Images) > 0 {
		refs := make([]string, len(req.Images))
		for i, img := range req.Images {
			refs[i] = dataURI(img)
		}
		body["images"] = refs
	}
	return body, ratio, nil
}

// ParseOpenAIDirectImageResponse parses OpenAI /v1/images/* JSON responses (b64_json or url).
func ParseOpenAIDirectImageResponse(raw []byte) (pngBytes []byte, downloadURL string, err error) {
	var parsed struct {
		Data []struct {
			B64JSON string `json:"b64_json"`
			URL     string `json:"url"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, "", fmt.Errorf("decode openai image response: %w", err)
	}
	if len(parsed.Data) == 0 {
		return nil, "", fmt.Errorf("openai image response returned empty data")
	}
	if b64 := strings.TrimSpace(parsed.Data[0].B64JSON); b64 != "" {
		b, err := base64.StdEncoding.DecodeString(b64)
		if err != nil {
			return nil, "", fmt.Errorf("decode openai b64_json: %w", err)
		}
		return b, "", nil
	}
	if u := strings.TrimSpace(parsed.Data[0].URL); u != "" {
		return nil, u, nil
	}
	return nil, "", fmt.Errorf("openai image response missing both b64_json and url")
}

// BuildGoogleDirectImageRequest builds a Google Gemini GenerateContent request with IMAGE modality.
func BuildGoogleDirectImageRequest(req ordo.ModelRequest, cfg connector.ModelConfig) (map[string]any, ordo.AspectRatio, error) {
	if req.WebSearch || cfg.WebSearch {
		return nil, "", ordo.Fatal(fmt.Errorf("%w: image generation does not support web_search", ordo.ErrInvalidConfig))
	}
	ratio := resolveAspectRatio(req.AspectRatio, cfg.AspectRatio)
	_, ratioStr, _, _ := aspectDimensions(ratio)

	parts := make([]map[string]any, 0, 1+len(req.Images))
	parts = append(parts, map[string]any{"text": buildImagePrompt(req)})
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

	body := map[string]any{
		"contents": []map[string]any{{"role": "user", "parts": parts}},
		"generationConfig": map[string]any{
			"responseModalities": []string{"IMAGE"},
			"imageConfig": map[string]any{
				"aspectRatio": ratioStr,
			},
		},
	}
	return body, ratio, nil
}

// ParseGoogleDirectImageResponse extracts raw PNG bytes from a Gemini GenerateContent IMAGE response.
func ParseGoogleDirectImageResponse(raw []byte) ([]byte, ordo.TokenUsage, error) {
	var parsed struct {
		Candidates []struct {
			Content struct {
				Parts []struct {
					InlineData *struct {
						MIMEType string `json:"mimeType"`
						Data     string `json:"data"`
					} `json:"inlineData"`
				} `json:"parts"`
			} `json:"content"`
		} `json:"candidates"`
		UsageMetadata struct {
			PromptTokenCount     int64 `json:"promptTokenCount"`
			CandidatesTokenCount int64 `json:"candidatesTokenCount"`
			ThoughtsTokenCount   int64 `json:"thoughtsTokenCount"`
		} `json:"usageMetadata"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, ordo.TokenUsage{}, fmt.Errorf("decode google image response: %w", err)
	}
	usage := ordo.TokenUsage{
		InputTokens:   parsed.UsageMetadata.PromptTokenCount,
		OutputTokens:  parsed.UsageMetadata.CandidatesTokenCount,
		ThoughtTokens: parsed.UsageMetadata.ThoughtsTokenCount,
	}
	for _, cand := range parsed.Candidates {
		for _, p := range cand.Content.Parts {
			if p.InlineData != nil && strings.TrimSpace(p.InlineData.Data) != "" {
				b, err := base64.StdEncoding.DecodeString(p.InlineData.Data)
				if err != nil {
					return nil, usage, fmt.Errorf("decode google image inlineData: %w", err)
				}
				return b, usage, nil
			}
		}
	}
	return nil, usage, fmt.Errorf("google image response missing inlineData")
}

// FinalizeImageResponse verifies PNG format, pads edges to match the exact requested aspect ratio
// when native resolution tiers have rounded dimensions, and builds lightweight JSON metadata for logs.
func FinalizeImageResponse(rawPNG []byte, ratio ordo.AspectRatio, model, requestID string, usage ordo.TokenUsage) (ordo.ModelResponse, error) {
	normalized, w, h, err := NormalizePNG(rawPNG, ratio)
	if err != nil {
		return ordo.ModelResponse{}, err
	}
	meta, err := json.Marshal(map[string]any{
		"mime_type":    "image/png",
		"width":        w,
		"height":       h,
		"aspect_ratio": string(ratio),
		"size_bytes":   len(normalized),
	})
	if err != nil {
		return ordo.ModelResponse{}, err
	}
	return ordo.ModelResponse{
		Output: meta,
		Images: []ordo.Image{
			{
				MIMEType: "image/png",
				Data:     normalized,
			},
		},
		ModelName: model,
		RequestID: requestID,
		Usage:     usage,
	}, nil
}

// NormalizePNG checks the PNG signature and pads edges to the smallest integer canvas matching ratio.
func NormalizePNG(raw []byte, ratio ordo.AspectRatio) ([]byte, int, int, error) {
	pngSig := []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'}
	if !bytes.HasPrefix(raw, pngSig) {
		return nil, 0, 0, fmt.Errorf("provider returned a non-PNG image")
	}
	cfg, err := png.DecodeConfig(bytes.NewReader(raw))
	if err != nil {
		return nil, 0, 0, fmt.Errorf("decode png config: %w", err)
	}
	if cfg.Width <= 0 || cfg.Height <= 0 {
		return nil, 0, 0, fmt.Errorf("invalid png dimensions %dx%d", cfg.Width, cfg.Height)
	}

	_, _, rx, ry := aspectDimensions(ratio)
	if int64(cfg.Width)*int64(ry) == int64(cfg.Height)*int64(rx) {
		return bytes.Clone(raw), cfg.Width, cfg.Height, nil
	}

	src, err := png.Decode(bytes.NewReader(raw))
	if err != nil {
		return nil, 0, 0, fmt.Errorf("decode png pixels: %w", err)
	}
	rgba := image.NewRGBA(image.Rect(0, 0, cfg.Width, cfg.Height))
	draw.Draw(rgba, rgba.Bounds(), src, src.Bounds().Min, draw.Src)

	unitX := (cfg.Width + rx - 1) / rx
	unitY := (cfg.Height + ry - 1) / ry
	unit := unitX
	if unitY > unit {
		unit = unitY
	}
	dstW := unit * rx
	dstH := unit * ry
	left := (dstW - cfg.Width) / 2
	top := (dstH - cfg.Height) / 2

	dst := image.NewRGBA(image.Rect(0, 0, dstW, dstH))
	for y := range dstH {
		sy := y - top
		if sy < 0 {
			sy = 0
		} else if sy >= cfg.Height {
			sy = cfg.Height - 1
		}
		for x := range dstW {
			sx := x - left
			if sx < 0 {
				sx = 0
			} else if sx >= cfg.Width {
				sx = cfg.Width - 1
			}
			dst.SetRGBA(x, y, rgba.RGBAAt(sx, sy))
		}
	}

	var buf bytes.Buffer
	if err := png.Encode(&buf, dst); err != nil {
		return nil, 0, 0, fmt.Errorf("encode padded png: %w", err)
	}
	return buf.Bytes(), dstW, dstH, nil
}
