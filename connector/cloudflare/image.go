package cloudflare

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"image"
	"image/draw"
	"image/png"
	"strings"
	"time"

	"github.com/gioext/ordo-go"
)

// AspectRatio specifies the target aspect ratio for generated images.
type AspectRatio string

const (
	AspectRatioDefault AspectRatio = ""
	AspectRatio16x9    AspectRatio = "16:9"
	AspectRatio2x3     AspectRatio = "2:3"
	AspectRatio1x1     AspectRatio = "1:1"
)

func (a AspectRatio) isValid() bool {
	switch a {
	case AspectRatioDefault, AspectRatio16x9, AspectRatio2x3, AspectRatio1x1:
		return true
	default:
		return false
	}
}

// ImageOption configures an ImageGenerator created by Client.ImageModel.
type ImageOption func(*imageConfig)

type imageConfig struct {
	protocol    Protocol
	aspectRatio AspectRatio
	quality     string
	resolution  string
	thinking    ThinkingLevel
}

// WithImageProtocol explicitly selects ProtocolGPTImage or ProtocolNanoBanana.
func WithImageProtocol(p Protocol) ImageOption {
	return func(c *imageConfig) {
		c.protocol = p
	}
}

// WithAspectRatio overrides DefaultAspectRatio (16:9).
func WithAspectRatio(ratio AspectRatio) ImageOption {
	return func(c *imageConfig) {
		c.aspectRatio = ratio
	}
}

// WithImageQuality overrides DefaultImageQuality ("high") for GPT Images.
func WithImageQuality(quality string) ImageOption {
	return func(c *imageConfig) {
		c.quality = quality
	}
}

// WithImageResolution overrides DefaultImageResolution ("1K") for NanoBanana.
func WithImageResolution(res string) ImageOption {
	return func(c *imageConfig) {
		c.resolution = res
	}
}

// WithImageThinking overrides DefaultThinking ("high") for NanoBanana.
func WithImageThinking(level ThinkingLevel) ImageOption {
	return func(c *imageConfig) {
		c.thinking = level
	}
}

// ImageRequest holds the prompt and optional reference images for image generation.
type ImageRequest struct {
	Prompt          string
	ReferenceImages []ordo.Image
	AspectRatio     AspectRatio
}

// ImageResponse holds the normalized PNG output and metadata from image generation.
type ImageResponse struct {
	Image       ordo.Image
	Width       int
	Height      int
	AspectRatio AspectRatio
	ModelName   string
	RequestID   string
	ElapsedMS   int64
}

// ImageGenerator generates PNG images via Cloudflare AI Gateway
// (GPT Images and Gemini NanoBanana) independently from Ordo's JSON step pipeline.
type ImageGenerator struct {
	client    *Client
	modelName string
	cfg       imageConfig
}

// ImageModel creates an ImageGenerator for an image generation model
// (e.g. "openai/gpt-image-2.6-sunburst", "google/nano-banana-3").
func (c *Client) ImageModel(name string, opts ...ImageOption) (*ImageGenerator, error) {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return nil, fmt.Errorf("%w: image model name is required", ordo.ErrInvalidConfig)
	}
	cfg := imageConfig{
		aspectRatio: DefaultAspectRatio,
		quality:     DefaultImageQuality,
		resolution:  DefaultImageResolution,
		thinking:    DefaultThinking,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.protocol == ProtocolAuto {
		p, err := detectProtocol(trimmed)
		if err != nil {
			return nil, err
		}
		cfg.protocol = p
	}
	if cfg.protocol != ProtocolGPTImage && cfg.protocol != ProtocolNanoBanana {
		return nil, fmt.Errorf("%w: %q is not a supported image model (use Client.Model for text/vision LLMs)", ordo.ErrInvalidConfig, trimmed)
	}
	if !cfg.aspectRatio.isValid() {
		return nil, fmt.Errorf("%w: invalid aspect ratio %q", ordo.ErrInvalidConfig, cfg.aspectRatio)
	}
	if cfg.aspectRatio == AspectRatioDefault {
		cfg.aspectRatio = DefaultAspectRatio
	}
	if !cfg.thinking.isValid() {
		return nil, fmt.Errorf("%w: invalid thinking level %q", ordo.ErrInvalidConfig, cfg.thinking)
	}
	if strings.TrimSpace(cfg.quality) == "" {
		cfg.quality = DefaultImageQuality
	}
	if strings.TrimSpace(cfg.resolution) == "" {
		cfg.resolution = DefaultImageResolution
	}
	return &ImageGenerator{
		client:    c,
		modelName: trimmed,
		cfg:       cfg,
	}, nil
}

// Generate invokes the Cloudflare image model, downloads the PNG, and pads edges if needed
// to match the exact requested aspect ratio.
func (g *ImageGenerator) Generate(ctx context.Context, req ImageRequest) (ImageResponse, error) {
	if strings.TrimSpace(req.Prompt) == "" {
		return ImageResponse{}, ordo.Fatal(fmt.Errorf("%w: image prompt is required", ordo.ErrInvalidConfig))
	}
	if !req.AspectRatio.isValid() {
		return ImageResponse{}, ordo.Fatal(fmt.Errorf("%w: invalid aspect ratio %q", ordo.ErrInvalidConfig, req.AspectRatio))
	}
	if err := validateImages(req.ReferenceImages); err != nil {
		return ImageResponse{}, err
	}
	ratio := req.AspectRatio
	if ratio == AspectRatioDefault {
		ratio = g.cfg.aspectRatio
	}

	start := time.Now()
	size, ratioStr, _, _ := aspectDimensions(ratio)
	refs := make([]string, len(req.ReferenceImages))
	for i, img := range req.ReferenceImages {
		refs[i] = dataURI(img)
	}

	var native map[string]any
	switch g.cfg.protocol {
	case ProtocolGPTImage:
		native = map[string]any{
			"prompt":        req.Prompt,
			"size":          size,
			"quality":       g.cfg.quality,
			"output_format": "png",
		}
		if len(refs) > 0 {
			native["images"] = refs
		}
	case ProtocolNanoBanana:
		native = map[string]any{
			"prompt":         req.Prompt,
			"aspect_ratio":   ratioStr,
			"resolution":     g.cfg.resolution,
			"thinking_level": string(g.cfg.thinking),
			"output_format":  "png",
		}
		if len(refs) > 0 {
			native["image_input"] = refs
		}
	}

	raw, reqID, err := g.client.run(ctx, g.modelName, native)
	if err != nil {
		return ImageResponse{}, err
	}

	var imgRes struct {
		Image string `json:"image"`
	}
	if err := json.Unmarshal(raw, &imgRes); err != nil {
		return ImageResponse{}, fmt.Errorf("decode cloudflare image result: %w", err)
	}
	if strings.TrimSpace(imgRes.Image) == "" {
		return ImageResponse{}, fmt.Errorf("cloudflare image response missing image URL")
	}

	pngBytes, err := downloadBytes(ctx, g.client.httpClient, imgRes.Image)
	if err != nil {
		return ImageResponse{}, err
	}

	normalized, w, h, err := normalizePNG(pngBytes, ratio)
	if err != nil {
		return ImageResponse{}, err
	}

	return ImageResponse{
		Image: ordo.Image{
			MIMEType: "image/png",
			Data:     normalized,
		},
		Width:       w,
		Height:      h,
		AspectRatio: ratio,
		ModelName:   g.modelName,
		RequestID:   reqID,
		ElapsedMS:   time.Since(start).Milliseconds(),
	}, nil
}

func aspectDimensions(ratio AspectRatio) (size string, ratioStr string, rx, ry int) {
	switch ratio {
	case AspectRatio2x3:
		return "1024x1536", "2:3", 2, 3
	case AspectRatio1x1:
		return "1024x1024", "1:1", 1, 1
	default:
		return "1536x864", "16:9", 16, 9
	}
}

func normalizePNG(raw []byte, ratio AspectRatio) ([]byte, int, int, error) {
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
	unit := max(unitX, unitY)
	dstW := unit * rx
	dstH := unit * ry
	left := (dstW - cfg.Width) / 2
	top := (dstH - cfg.Height) / 2

	dst := image.NewRGBA(image.Rect(0, 0, dstW, dstH))
	for y := range dstH {
		sy := min(max(y-top, 0), cfg.Height-1)
		for x := range dstW {
			sx := min(max(x-left, 0), cfg.Width-1)
			dst.SetRGBA(x, y, rgba.RGBAAt(sx, sy))
		}
	}

	var buf bytes.Buffer
	if err := png.Encode(&buf, dst); err != nil {
		return nil, 0, 0, fmt.Errorf("encode padded png: %w", err)
	}
	return buf.Bytes(), dstW, dstH, nil
}
