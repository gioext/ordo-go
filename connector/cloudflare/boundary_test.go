//go:build integration

package cloudflare_test

import (
	"bytes"
	"context"
	"encoding/json"
	"image"
	"image/color"
	"image/png"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gioext/ordo-go"
	"github.com/gioext/ordo-go/connector/cloudflare"
)

func requireCloudflareClient(t *testing.T) *cloudflare.Client {
	t.Helper()
	accountID := strings.TrimSpace(os.Getenv("CF_ACCOUNT_ID"))
	apiToken := strings.TrimSpace(os.Getenv("CF_AI_API_TOKEN"))
	if accountID == "" || apiToken == "" {
		t.Fatalf("CF_ACCOUNT_ID and CF_AI_API_TOKEN must be set to run integration boundary tests")
	}
	cf, err := cloudflare.New(accountID, apiToken)
	if err != nil {
		t.Fatalf("cloudflare.New: %v", err)
	}
	return cf
}

func solidPNG(t *testing.T, c color.RGBA) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, 32, 32))
	for y := range 32 {
		for x := range 32 {
			img.SetRGBA(x, y, c)
		}
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatalf("encode solid png: %v", err)
	}
	return buf.Bytes()
}

func TestCloudflareBoundary_LanguageModels_StructuredJSONAndVision(t *testing.T) {
	cf := requireCloudflareClient(t)

	personSchema := json.RawMessage(`{
		"type": "object",
		"additionalProperties": false,
		"required": ["name", "age"],
		"properties": {
			"name": {"type": "string", "description": "Person's full name without honorifics"},
			"age": {"type": ["integer", "null"], "description": "Explicitly stated age, or null if undisclosed"}
		}
	}`)
	colorSchema := json.RawMessage(`{
		"type": "object",
		"additionalProperties": false,
		"required": ["first", "second"],
		"properties": {
			"first": {"type": "string", "description": "Lowercase English color name of the first image"},
			"second": {"type": "string", "description": "Lowercase English color name of the second image"}
		}
	}`)

	redPNG := solidPNG(t, color.RGBA{R: 255, G: 0, B: 0, A: 255})
	bluePNG := solidPNG(t, color.RGBA{R: 0, G: 0, B: 255, A: 255})

	models := []string{
		"openai/gpt-6-luna",
		"anthropic/claude-sonnet-5.5",
		"google/gemini-4-neon",
	}

	for _, modelName := range models {
		t.Run(modelName, func(t *testing.T) {
			conn, err := cf.Model(modelName)
			if err != nil {
				t.Fatalf("cf.Model(%s): %v", modelName, err)
			}

			ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
			defer cancel()

			res, err := conn.Call(ctx, ordo.ModelRequest{
				Role:         ordo.RoleWorker,
				SystemPrompt: "Extract the person's full name (without honorifics) and explicitly stated age. Do not guess undisclosed age; return null.",
				Input:        json.RawMessage(`{"text":"担当者は田中花子さんです。年齢は公表していません。"}`),
				OutputSchema: personSchema,
			})
			if err != nil {
				t.Fatalf("structured JSON call failed: %v", err)
			}
			var person struct {
				Name string `json:"name"`
				Age  *int   `json:"age"`
			}
			if err := json.Unmarshal(res.Output, &person); err != nil {
				t.Fatalf("decode structured output %s: %v", res.Output, err)
			}
			if person.Name != "田中花子" || person.Age != nil {
				t.Fatalf("unexpected extracted person: got %+v (raw=%s)", person, res.Output)
			}
			if res.Usage.InputTokens == 0 || res.Usage.OutputTokens == 0 {
				t.Fatalf("expected non-zero token usage, got %+v", res.Usage)
			}

			visRes, err := conn.Call(ctx, ordo.ModelRequest{
				Role:         ordo.RoleWorker,
				SystemPrompt: "Identify the colors of the two supplied images in order using lowercase English color names.",
				Input:        json.RawMessage(`{"task":"identify_two_colors"}`),
				Images: []ordo.Image{
					{MIMEType: "image/png", Data: redPNG},
					{MIMEType: "image/png", Data: bluePNG},
				},
				OutputSchema: colorSchema,
			})
			if err != nil {
				t.Fatalf("vision call failed: %v", err)
			}
			var colors struct {
				First  string `json:"first"`
				Second string `json:"second"`
			}
			if err := json.Unmarshal(visRes.Output, &colors); err != nil {
				t.Fatalf("decode vision output %s: %v", visRes.Output, err)
			}
			if strings.ToLower(colors.First) != "red" || strings.ToLower(colors.Second) != "blue" {
				t.Fatalf("unexpected vision colors: got %+v (raw=%s)", colors, visRes.Output)
			}
		})
	}
}

func TestCloudflareBoundary_WebSearch(t *testing.T) {
	cf := requireCloudflareClient(t)

	schema := json.RawMessage(`{
		"type": "object",
		"additionalProperties": false,
		"required": ["official_domain"],
		"properties": {
			"official_domain": {"type": "string", "description": "Official domain of the Go programming language"}
		}
	}`)

	for _, modelName := range []string{"openai/gpt-6-luna", "google/gemini-4-neon"} {
		t.Run(modelName, func(t *testing.T) {
			conn, err := cf.Model(modelName)
			if err != nil {
				t.Fatalf("cf.Model(%s): %v", modelName, err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
			defer cancel()

			res, err := conn.Call(ctx, ordo.ModelRequest{
				Role:         ordo.RoleWorker,
				SystemPrompt: "Use web search to verify the official website domain of the Go programming language.",
				Input:        json.RawMessage(`{"query":"Go programming language official website"}`),
				OutputSchema: schema,
				WebSearch:    true,
			})
			if err != nil {
				t.Fatalf("web search call failed: %v", err)
			}
			var got struct {
				OfficialDomain string `json:"official_domain"`
			}
			if err := json.Unmarshal(res.Output, &got); err != nil {
				t.Fatalf("decode output %s: %v", res.Output, err)
			}
			if !strings.Contains(strings.ToLower(got.OfficialDomain), "go.dev") {
				t.Fatalf("expected official_domain containing go.dev, got %q", got.OfficialDomain)
			}
		})
	}
}

func TestCloudflareBoundary_ImageModels(t *testing.T) {
	cf := requireCloudflareClient(t)
	bluePNG := solidPNG(t, color.RGBA{R: 0, G: 80, B: 220, A: 255})

	models := []string{
		"openai/gpt-image-2.6-sunburst",
		"google/nano-banana-3",
	}

	for _, modelName := range models {
		t.Run(modelName, func(t *testing.T) {
			gen, err := cf.ImageModel(modelName, cloudflare.WithAspectRatio(cloudflare.AspectRatio16x9))
			if err != nil {
				t.Fatalf("cf.ImageModel(%s): %v", modelName, err)
			}

			for _, tc := range []struct {
				name string
				refs []ordo.Image
			}{
				{name: "without_reference", refs: nil},
				{name: "with_reference", refs: []ordo.Image{{MIMEType: "image/png", Data: bluePNG}}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
					defer cancel()

					res, err := gen.Generate(ctx, cloudflare.ImageRequest{
						Prompt:          "Generate a clean wide landscape illustration of a white sailboat on a calm blue lake with distant hills. Simple bold flat shapes. No text.",
						ReferenceImages: tc.refs,
						AspectRatio:     cloudflare.AspectRatio16x9,
					})
					if err != nil {
						t.Fatalf("image generation failed: %v", err)
					}
					if res.Image.MIMEType != "image/png" || len(res.Image.Data) == 0 {
						t.Fatalf("expected non-empty PNG image, got mime=%q len=%d", res.Image.MIMEType, len(res.Image.Data))
					}
					cfg, err := png.DecodeConfig(bytes.NewReader(res.Image.Data))
					if err != nil {
						t.Fatalf("decode generated PNG: %v", err)
					}
					if cfg.Width*9 != cfg.Height*16 {
						t.Fatalf("expected 16:9 PNG, got %dx%d", cfg.Width, cfg.Height)
					}
				})
			}
		})
	}
}

func TestCloudflareBoundary_FatalClassification(t *testing.T) {
	cf := requireCloudflareClient(t)

	t.Run("invalid_credentials", func(t *testing.T) {
		accountID := strings.TrimSpace(os.Getenv("CF_ACCOUNT_ID"))
		badCF, err := cloudflare.New(accountID, "invalid-token-for-boundary-test")
		if err != nil {
			t.Fatalf("cloudflare.New: %v", err)
		}
		conn, err := badCF.Model("openai/gpt-6-luna")
		if err != nil {
			t.Fatalf("badCF.Model: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		_, err = conn.Call(ctx, ordo.ModelRequest{
			Role:         ordo.RoleWorker,
			SystemPrompt: "Reply with JSON.",
			Input:        json.RawMessage(`{"ping":true}`),
		})
		if err == nil || !ordo.IsFatal(err) {
			t.Fatalf("expected Fatal error for invalid token, got: %v", err)
		}
	})

	t.Run("unknown_model", func(t *testing.T) {
		conn, err := cf.Model("openai/nonexistent-model-ordo-boundary-test")
		if err != nil {
			t.Fatalf("cf.Model: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		_, err = conn.Call(ctx, ordo.ModelRequest{
			Role:         ordo.RoleWorker,
			SystemPrompt: "Reply with JSON.",
			Input:        json.RawMessage(`{"ping":true}`),
		})
		if err == nil || !ordo.IsFatal(err) {
			t.Fatalf("expected Fatal error for unknown model, got: %v", err)
		}
	})

	t.Run("invalid_schema", func(t *testing.T) {
		conn, err := cf.Model("openai/gpt-6-luna")
		if err != nil {
			t.Fatalf("cf.Model: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		// OpenAI strict json_schema rejects untyped properties and missing additionalProperties=false.
		badSchema := json.RawMessage(`{"type":"object","properties":{"x":{"description":"missing type"}}}`)
		_, err = conn.Call(ctx, ordo.ModelRequest{
			Role:         ordo.RoleWorker,
			SystemPrompt: "Reply with JSON.",
			Input:        json.RawMessage(`{"ping":true}`),
			OutputSchema: badSchema,
		})
		if err == nil || !ordo.IsFatal(err) {
			t.Fatalf("expected Fatal error for invalid strict schema, got: %v", err)
		}
	})
}
