//go:build integration

package ordo_test

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gioext/ordo-go"
	"github.com/gioext/ordo-go/connector/cloudflare"
)

func requireCloudflareModels(t *testing.T) (worker ordo.Connector, reviewer ordo.Connector) {
	t.Helper()
	accountID := strings.TrimSpace(os.Getenv("CF_ACCOUNT_ID"))
	apiToken := strings.TrimSpace(os.Getenv("CF_AI_API_TOKEN"))
	if accountID == "" || apiToken == "" {
		t.Fatalf("CF_ACCOUNT_ID and CF_AI_API_TOKEN must be set to run E2E tests")
	}
	cf, err := cloudflare.New(accountID, apiToken)
	if err != nil {
		t.Fatalf("cloudflare.New: %v", err)
	}
	worker, err = cf.Model("openai/gpt-6-luna")
	if err != nil {
		t.Fatalf("cf.Model worker: %v", err)
	}
	reviewer, err = cf.Model("anthropic/claude-sonnet-5.5")
	if err != nil {
		t.Fatalf("cf.Model reviewer: %v", err)
	}
	return worker, reviewer
}

func TestWorkflowE2E_StepFinalizeAction(t *testing.T) {
	workerModel, reviewModel := requireCloudflareModels(t)

	var persisted struct {
		RunID    string `json:"run_id"`
		Products []struct {
			Name     string `json:"name"`
			PriceJPY int    `json:"price_jpy"`
			Washable bool   `json:"washable"`
		} `json:"products"`
	}

	wf, err := ordo.New(
		ordo.WithParallelism(2),
		ordo.WithCallTimeout(4*time.Minute),
		ordo.WithDefaultConnector(workerModel),
		ordo.WithDefaultReviewConnector(reviewModel),
		ordo.WithContext(json.RawMessage(`{"domain":"example.com","currency":"JPY"}`)),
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
		Validate: func(_ context.Context, _, out json.RawMessage) (*ordo.Violation, error) {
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
		Validate: func(_ context.Context, _, out json.RawMessage) (*ordo.Violation, error) {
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

	if err := wf.AddAction("persist", func(_ context.Context, run *ordo.RunView) (ordo.ActionResult, error) {
		if items, ok := run.AcceptedItems("extract-specs"); !ok || len(items) != 2 {
			t.Fatalf("expected 2 accepted items from extract-specs via shared RunView, got ok=%v len=%d", ok, len(items))
		}
		finalOut, ok := run.StageOutput("assemble")
		if !ok {
			t.Fatalf("expected assemble output via shared RunView")
		}
		if err := json.Unmarshal(finalOut, &persisted); err != nil {
			return ordo.ActionResult{}, err
		}
		persisted.RunID = run.RunID()
		return ordo.ActionResult{Output: finalOut, Reason: "persisted"}, nil
	}); err != nil {
		t.Fatalf("AddAction: %v", err)
	}

	input := json.RawMessage(`[
		{"key":"p1","payload":{"memo":"商品名: エアフィット枕。価格: 12800円。丸洗い可能。"}},
		{"key":"p2","payload":{"memo":"商品名: クラウド低反発枕。価格: 8900円。洗濯不可（カバーのみ洗濯可、本体は水洗い不可）。"}}
	]`)

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()

	res, err := wf.Run(ctx, input)
	if err != nil {
		t.Fatalf("wf.Run: %v", err)
	}
	if res.Status != ordo.StatusCompleted || res.Degraded {
		t.Fatalf("expected clean StatusCompleted, got status=%s degraded=%v reason=%q", res.Status, res.Degraded, res.Reason)
	}
	if persisted.RunID == "" || persisted.RunID != res.RunID {
		t.Fatalf("expected consistent RunID between RunView and RunResult")
	}
	if len(res.Stages) != 3 {
		t.Fatalf("expected 3 stage logs, got %d", len(res.Stages))
	}
	if len(res.Stages[0].Executions) < 4 {
		t.Fatalf("expected worker+review execution logs under extract-specs stage, got %d", len(res.Stages[0].Executions))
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
	if res.TotalUsage.InputTokens == 0 || res.TotalUsage.OutputTokens == 0 {
		t.Fatalf("expected non-zero TotalUsage, got %+v", res.TotalUsage)
	}
}

func TestWorkflowE2E_ExploreBreadthExpansion(t *testing.T) {
	workerModel, reviewModel := requireCloudflareModels(t)

	wf, err := ordo.New(
		ordo.WithParallelism(2),
		ordo.WithCallTimeout(4*time.Minute),
		ordo.WithDefaultConnector(workerModel),
		ordo.WithDefaultReviewConnector(reviewModel),
	)
	if err != nil {
		t.Fatalf("ordo.New: %v", err)
	}

	itemOutSchema := json.RawMessage(`{
		"type": "object",
		"additionalProperties": false,
		"required": ["axis", "summary"],
		"properties": {
			"axis": {"type": "string"},
			"summary": {"type": "string"}
		}
	}`)
	taskPayloadSchema := json.RawMessage(`{
		"type": "object",
		"additionalProperties": false,
		"required": ["axis", "focus"],
		"properties": {
			"axis": {"type": "string", "description": "Evaluation axis name"},
			"focus": {"type": "string", "description": "Specific aspect to summarize"}
		}
	}`)

	if err := wf.AddExplore(ordo.Explore{
		Name: "explore-axes",
		Step: ordo.Step{
			Goal:         "Produce concise Japanese evaluation summaries for pillow selection axes.",
			Instruction:  "Return the given axis name and a concise factual summary (1-2 sentences in Japanese) addressing the focus.",
			OutputSchema: itemOutSchema,
			Validate: func(_ context.Context, _, out json.RawMessage) (*ordo.Violation, error) {
				var v struct {
					Axis    string `json:"axis"`
					Summary string `json:"summary"`
				}
				if err := json.Unmarshal(out, &v); err != nil || strings.TrimSpace(v.Axis) == "" || strings.TrimSpace(v.Summary) == "" {
					return &ordo.Violation{Kind: ordo.ViolationMechanical, Location: "output", ImpactOrRequirement: "axis and summary must be non-empty"}, nil
				}
				return nil, nil
			},
		},
		Coverage: ordo.Coverage{
			Connector:         workerModel,
			Criteria:          "A pillow buyer guide MUST cover both of these required axes: (1) 'soft_low_rebound' (低反発) and (2) 'firm_high_rebound' (高反発). If either required axis is missing from accepted items, mark sufficient=false and add exactly one supplementary gap task for the missing axis.",
			TaskPayloadSchema: taskPayloadSchema,
		},
		MaxRounds: 2,
		Satisfied: ordo.RequireAtLeast(2),
	}); err != nil {
		t.Fatalf("AddExplore: %v", err)
	}

	// Start with only 1 of the 2 required axes so Coverage triggers round 2.
	initial := json.RawMessage(`[
		{"key":"soft_low_rebound","payload":{"axis":"soft_low_rebound","focus":"低反発枕のフィット感と注意点"}}
	]`)

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()

	res, err := wf.Run(ctx, initial)
	if err != nil {
		t.Fatalf("wf.Run explore: %v", err)
	}
	if res.Status != ordo.StatusCompleted {
		t.Fatalf("expected StatusCompleted after round 2 supplement, got status=%s reason=%q", res.Status, res.Reason)
	}
	if len(res.Stages) != 1 {
		t.Fatalf("expected 1 explore stage log, got %d", len(res.Stages))
	}
	st := res.Stages[0]
	if len(st.AcceptedKeys) < 2 {
		t.Fatalf("expected >= 2 accepted items after breadth expansion, got keys=%v", st.AcceptedKeys)
	}

	var sawCoverage, sawRound2 bool
	for _, ex := range st.Executions {
		if ex.Role == ordo.RoleCoverage && ex.Coverage != nil && !ex.Coverage.Sufficient {
			sawCoverage = true
		}
		if ex.Role == ordo.RoleWorker && ex.Round == 2 {
			sawRound2 = true
		}
	}
	if !sawCoverage || !sawRound2 {
		t.Fatalf("expected coverage gap detection and round 2 worker execution, sawCoverage=%v sawRound2=%v", sawCoverage, sawRound2)
	}
}

func TestWorkflowE2E_DegradationAndIncompleteGuardsPersist(t *testing.T) {
	workerModel, _ := requireCloudflareModels(t)

	priceSchema := json.RawMessage(`{
		"type": "object",
		"additionalProperties": false,
		"required": ["name", "price_jpy"],
		"properties": {
			"name": {"type": "string"},
			"price_jpy": {"type": "integer"}
		}
	}`)

	// Item "ok" satisfies >= 10000 JPY; item "cheap" is 1000 JPY and cannot satisfy >= 10000 JPY without fabrication,
	// so Validate exhausts MaxAttempts (2) and excludes "cheap".
	input := json.RawMessage(`[
		{"key":"ok","payload":{"memo":"商品名: プレミアム枕。価格: 15000円。"}},
		{"key":"cheap","payload":{"memo":"商品名: エコノミー枕。価格: 1000円。"}}
	]`)

	buildWorkflow := func(t *testing.T, satisfied ordo.SatisfiedFunc, persisted *bool) *ordo.Ordo {
		t.Helper()
		wf, err := ordo.New(
			ordo.WithParallelism(2),
			ordo.WithMaxAttempts(2),
			ordo.WithCallTimeout(3*time.Minute),
			ordo.WithDefaultConnector(workerModel),
		)
		if err != nil {
			t.Fatalf("ordo.New: %v", err)
		}
		if err := wf.AddStep(ordo.Step{
			Name:         "filter-premium",
			Goal:         "Extract the exact product name and integer price stated in the memo without altering numbers.",
			Instruction:  "Extract name and exact price_jpy from the memo. Never invent or inflate prices.",
			OutputSchema: priceSchema,
			Validate: func(_ context.Context, _, out json.RawMessage) (*ordo.Violation, error) {
				var p struct {
					Name     string `json:"name"`
					PriceJPY int    `json:"price_jpy"`
				}
				if err := json.Unmarshal(out, &p); err != nil {
					return &ordo.Violation{Kind: ordo.ViolationMechanical, Location: "output", ImpactOrRequirement: "valid JSON required"}, nil
				}
				if p.PriceJPY < 10000 {
					return &ordo.Violation{Kind: ordo.ViolationMechanical, Location: "price_jpy", ImpactOrRequirement: "premium tier requires price_jpy >= 10000"}, nil
				}
				return nil, nil
			},
			Satisfied: satisfied,
		}); err != nil {
			t.Fatalf("AddStep: %v", err)
		}
		if err := wf.AddAction("persist", func(_ context.Context, run *ordo.RunView) (ordo.ActionResult, error) {
			*persisted = true
			return ordo.ActionResult{Output: run.LastOutput(), Reason: "persisted"}, nil
		}); err != nil {
			t.Fatalf("AddAction: %v", err)
		}
		return wf
	}

	t.Run("degraded_completed", func(t *testing.T) {
		var persisted bool
		wf := buildWorkflow(t, ordo.RequireAtLeast(1), &persisted)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()

		res, err := wf.Run(ctx, input)
		if err != nil {
			t.Fatalf("wf.Run: %v", err)
		}
		if res.Status != ordo.StatusCompleted || !res.Degraded {
			t.Fatalf("expected StatusCompleted with Degraded=true, got status=%s degraded=%v reason=%q", res.Status, res.Degraded, res.Reason)
		}
		if !persisted {
			t.Fatalf("expected persist action to run on degraded completion")
		}
		if len(res.Stages[0].AcceptedKeys) != 1 || len(res.Stages[0].ExcludedKeys) != 1 {
			t.Fatalf("expected 1 accepted and 1 excluded, got accepted=%v excluded=%v", res.Stages[0].AcceptedKeys, res.Stages[0].ExcludedKeys)
		}
	})

	t.Run("incomplete_skips_persist", func(t *testing.T) {
		var persisted bool
		wf := buildWorkflow(t, ordo.RequireAll(), &persisted)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()

		res, err := wf.Run(ctx, input)
		if err != nil {
			t.Fatalf("wf.Run: %v", err)
		}
		if res.Status != ordo.StatusIncomplete || !res.Degraded {
			t.Fatalf("expected StatusIncomplete with Degraded=true, got status=%s degraded=%v reason=%q", res.Status, res.Degraded, res.Reason)
		}
		if persisted {
			t.Fatalf("persist action MUST NOT run when upstream stage is StatusIncomplete")
		}
	})
}
