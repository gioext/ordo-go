//go:build integration

package ordo_test

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gioext/ordo-go"
	"github.com/gioext/ordo-go/connector/cloudflare"
)

func TestWorkflowE2E_CloudflarePipeline(t *testing.T) {
	accountID := strings.TrimSpace(os.Getenv("CF_ACCOUNT_ID"))
	apiToken := strings.TrimSpace(os.Getenv("CF_AI_API_TOKEN"))
	if accountID == "" || apiToken == "" {
		t.Fatalf("CF_ACCOUNT_ID and CF_AI_API_TOKEN must be set to run E2E tests")
	}

	cf, err := cloudflare.New(accountID, apiToken)
	if err != nil {
		t.Fatalf("cloudflare.New: %v", err)
	}
	workerModel, err := cf.Model("openai/gpt-6-luna")
	if err != nil {
		t.Fatalf("cf.Model worker: %v", err)
	}
	reviewModel, err := cf.Model("anthropic/claude-sonnet-5.5")
	if err != nil {
		t.Fatalf("cf.Model review: %v", err)
	}

	var (
		logBuf    bytes.Buffer
		savedRun  ordo.WorkflowRun
		persisted struct {
			RunID    string `json:"run_id"`
			Products []struct {
				Name     string `json:"name"`
				PriceJPY int    `json:"price_jpy"`
				Washable bool   `json:"washable"`
			} `json:"products"`
		}
	)

	wf, err := ordo.New(
		ordo.WithParallelism(2),
		ordo.WithCallTimeout(4*time.Minute),
		ordo.WithDefaultConnector(workerModel),
		ordo.WithDefaultReviewConnector(reviewModel),
		ordo.WithContext(json.RawMessage(`{"domain":"example.com","currency":"JPY"}`)),
		ordo.WithEventSink(ordo.NewJSONLSink(&logBuf)),
		ordo.WithRunLogSink(ordo.RunLogSinkFunc(func(_ context.Context, run ordo.WorkflowRun) error {
			savedRun = run
			return nil
		})),
	)
	if err != nil {
		t.Fatalf("ordo.New: %v", err)
	}

	extractSchema := json.RawMessage(`{
		"type": "object",
		"additionalProperties": false,
		"required": ["name", "price_jpy", "washable"],
		"properties": {
			"name": {"type": "string"},
			"price_jpy": {"type": "integer"},
			"washable": {"type": "boolean"}
		}
	}`)

	if err := wf.AddStep(ordo.Step{
		Name:         "extract-specs",
		Goal:         "Extract exact product name, integer JPY price, and washability from the supplied memo.",
		Instruction:  "Extract name, price_jpy (integer), and washable (boolean) strictly from the payload memo.",
		OutputSchema: extractSchema,
		Validate: func(_ context.Context, _, out json.RawMessage, _ []ordo.Image) (*ordo.Violation, error) {
			var p struct {
				Name     string `json:"name"`
				PriceJPY int    `json:"price_jpy"`
			}
			if err := json.Unmarshal(out, &p); err != nil {
				return &ordo.Violation{Kind: ordo.ViolationMechanical, Location: "output", ImpactOrRequirement: "must be valid JSON"}, nil
			}
			if strings.TrimSpace(p.Name) == "" || p.PriceJPY <= 0 {
				return &ordo.Violation{Kind: ordo.ViolationMechanical, Location: "name/price_jpy", ImpactOrRequirement: "name must be non-empty and price_jpy > 0"}, nil
			}
			return nil, nil
		},
		Review: &ordo.Review{
			Criteria: "All extracted values (name, price_jpy, washable) must faithfully match the input memo with no fabrication.",
		},
		Satisfied: ordo.RequireAll(),
	}); err != nil {
		t.Fatalf("AddStep: %v", err)
	}

	finalSchema := json.RawMessage(`{
		"type": "object",
		"additionalProperties": false,
		"required": ["products"],
		"properties": {
			"products": {
				"type": "array",
				"items": {
					"type": "object",
					"additionalProperties": false,
					"required": ["name", "price_jpy", "washable"],
					"properties": {
						"name": {"type": "string"},
						"price_jpy": {"type": "integer"},
						"washable": {"type": "boolean"}
					}
				}
			}
		}
	}`)

	if err := wf.AddFinalize(ordo.Finalize{
		Name:         "assemble",
		Goal:         "Combine all accepted product records into one clean JSON array without altering any values.",
		Connector:    reviewModel,
		Instruction:  "Combine the accepted items' payloads into a products array preserving all names, prices, and washability flags exactly.",
		OutputSchema: finalSchema,
		Validate: func(_ context.Context, _, out json.RawMessage, _ []ordo.Image) (*ordo.Violation, error) {
			var res struct {
				Products []json.RawMessage `json:"products"`
			}
			if err := json.Unmarshal(out, &res); err != nil || len(res.Products) != 2 {
				return &ordo.Violation{Kind: ordo.ViolationMechanical, Location: "products", ImpactOrRequirement: "must contain exactly 2 products"}, nil
			}
			return nil, nil
		},
	}); err != nil {
		t.Fatalf("AddFinalize: %v", err)
	}

	if err := wf.AddAction("persist", func(ctx context.Context, input json.RawMessage) (ordo.ActionResult, error) {
		view, ok := ordo.RunFromContext(ctx)
		if !ok {
			t.Fatalf("expected RunView in context")
		}
		if err := json.Unmarshal(input, &persisted); err != nil {
			return ordo.ActionResult{}, err
		}
		persisted.RunID = view.RunID()
		return ordo.ActionResult{Output: input, Reason: "persisted"}, nil
	}); err != nil {
		t.Fatalf("AddAction: %v", err)
	}

	input := json.RawMessage(`[
		{"key":"p1","payload":{"memo":"商品名: エアフィット枕。価格: 12800円。丸洗い可能。"}},
		{"key":"p2","payload":{"memo":"商品名: クラウド低反発枕。価格: 8900円。洗濯不可（カバーのみ洗濯可、本体は水洗い不可）。"}}
	]`)

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()

	run, err := wf.Run(ctx, input)
	if err != nil {
		t.Fatalf("wf.Run: %v", err)
	}
	if run.Status != ordo.StatusCompleted {
		t.Fatalf("expected StatusCompleted, got %s (reason=%q)", run.Status, run.Reason)
	}
	if persisted.RunID == "" || persisted.RunID != run.RunID || savedRun.RunID != run.RunID {
		t.Fatalf("expected consistent RunID across Action, RunLogSink, and return value")
	}
	if len(persisted.Products) != 2 {
		t.Fatalf("expected 2 persisted products, got %+v", persisted.Products)
	}

	byName := make(map[string]struct {
		price    int
		washable bool
	})
	for _, p := range persisted.Products {
		byName[p.Name] = struct {
			price    int
			washable bool
		}{p.PriceJPY, p.Washable}
	}
	if p1, ok := byName["エアフィット枕"]; !ok || p1.price != 12800 || !p1.washable {
		t.Fatalf("unexpected p1 result: %+v", persisted.Products)
	}
	if p2, ok := byName["クラウド低反発枕"]; !ok || p2.price != 8900 || p2.washable {
		t.Fatalf("unexpected p2 result: %+v", persisted.Products)
	}
	if run.TotalUsage.InputTokens == 0 || run.TotalUsage.OutputTokens == 0 {
		t.Fatalf("expected non-zero TotalUsage, got %+v", run.TotalUsage)
	}
	for i, line := range strings.Split(strings.TrimSpace(logBuf.String()), "\n") {
		if !json.Valid([]byte(line)) {
			t.Fatalf("invalid JSONL event line %d: %s", i, line)
		}
	}
}
