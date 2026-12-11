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

// TestWorkflowE2E_ExploreCollectPolishPersist verifies the canonical AI system pipeline:
// 1. Single ModelStep (plan axes -> output array)
// 2. Parallel ModelStep (enqueue axes via Tasks -> parallel collection + individual review)
// 3. Single ModelStep (aggregate & final polish with MaxAttempts: 1, Review: nil)
// 4. Func stage (persist using shared RunView)
func TestWorkflowE2E_ExploreCollectPolishPersist(t *testing.T) {
	workerModel, reviewModel := requireCloudflareModels(t)

	type axisSpec struct {
		Key   string `json:"key" desc:"Short unique snake_case key" schema:"minLength=1"`
		Topic string `json:"topic" desc:"Comparison axis topic in Japanese" schema:"minLength=1"`
	}
	type axesPlan struct {
		Axes []axisSpec `json:"axes" desc:"Exactly 2 distinct comparison axes" schema:"minItems=2,maxItems=2"`
	}
	type axisFinding struct {
		Axis    string `json:"axis" desc:"Axis name" schema:"minLength=1"`
		Summary string `json:"summary" desc:"Concise Japanese summary (1-2 sentences)" schema:"minLength=1"`
	}
	type finalGuide struct {
		Title    string        `json:"title" desc:"Guide title in Japanese" schema:"minLength=1"`
		Findings []axisFinding `json:"findings" desc:"Combined accepted findings" schema:"minItems=2,maxItems=2"`
	}

	var persisted struct {
		RunID string
		Guide finalGuide
	}

	wf, err := ordo.New(
		ordo.WithParallelism(2),
		ordo.WithCallTimeout(4*time.Minute),
		ordo.WithDefaultConnector(workerModel),
		ordo.WithDefaultReviewConnector(reviewModel),
		ordo.WithContext(json.RawMessage(`{"domain":"example.com","locale":"ja-JP"}`)),
	)
	if err != nil {
		t.Fatalf("ordo.New: %v", err)
	}

	// 1. Single ModelStep: enumerate exploration axes
	if err := wf.AddModel(ordo.ModelStep{
		Name:         "plan-axes",
		Goal:         "List exactly 2 distinct pillow comparison axes.",
		Instruction:  "Output exactly 2 distinct pillow comparison axes covering 'soft_low_rebound' (低反発) and 'firm_high_rebound' (高反発).",
		OutputSchema: ordo.MustOutputSchema[axesPlan](),
		Review: &ordo.Review{
			Criteria: "Must contain 2 distinct axes covering both low-rebound and high-rebound pillows.",
		},
	}); err != nil {
		t.Fatalf("AddModel plan-axes: %v", err)
	}

	// 2. Parallel ModelStep: enqueue the axes array as parallel tasks
	if err := wf.AddModel(ordo.ModelStep{
		Name:         "collect",
		Goal:         "Produce a concise Japanese evaluation summary for the assigned pillow axis.",
		Instruction:  "Write a factual 1-2 sentence Japanese summary explaining the assigned axis topic.",
		OutputSchema: ordo.MustOutputSchema[axisFinding](),
		Tasks: func(_ context.Context, run *ordo.RunView) ([]ordo.Item, error) {
			raw, ok := run.StageOutput("plan-axes")
			if !ok {
				t.Fatalf("expected plan-axes output in RunView")
			}
			var plan axesPlan
			if err := json.Unmarshal(raw, &plan); err != nil {
				return nil, err
			}
			items := make([]ordo.Item, len(plan.Axes))
			for i, ax := range plan.Axes {
				b, err := json.Marshal(ax)
				if err != nil {
					return nil, err
				}
				items[i] = ordo.Item{Key: ax.Key, Payload: b}
			}
			return items, nil
		},
		Review: &ordo.Review{
			Criteria: "Summary must be in Japanese and accurately address the assigned axis without contradicting it.",
		},
		Satisfied: ordo.RequireAll(),
	}); err != nil {
		t.Fatalf("AddModel collect: %v", err)
	}

	// 3. Single ModelStep (final polish: MaxAttempts=1, Review=nil, receives array from LastOutput as 1 task)
	if err := wf.AddModel(ordo.ModelStep{
		Name:         "polish",
		Goal:         "Combine all accepted findings into one clean guide without altering facts.",
		Connector:    reviewModel,
		Instruction:  "Create a concise Japanese title and combine the accepted findings verbatim into the findings array.",
		OutputSchema: ordo.MustOutputSchema[finalGuide](),
		MaxAttempts:  1,
	}); err != nil {
		t.Fatalf("AddModel polish: %v", err)
	}

	// 4. Func stage: persist using shared RunView
	if err := wf.AddFunc("persist", func(_ context.Context, run *ordo.RunView) (ordo.FuncResult, error) {
		items, ok := run.AcceptedItems("collect")
		if !ok || len(items) != 2 {
			t.Fatalf("expected 2 accepted items from collect, got ok=%v len=%d", ok, len(items))
		}
		out, ok := run.StageOutput("polish")
		if !ok {
			t.Fatalf("expected polish output in RunView")
		}
		if err := json.Unmarshal(out, &persisted.Guide); err != nil {
			return ordo.FuncResult{}, err
		}
		persisted.RunID = run.RunID()
		return ordo.FuncResult{Output: out, Reason: "persisted"}, nil
	}); err != nil {
		t.Fatalf("AddFunc persist: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()

	res, err := wf.Run(ctx, json.RawMessage(`{"theme":"おすすめ枕の選び方"}`))
	if err != nil {
		t.Fatalf("wf.Run: %v", err)
	}
	if res.Status != ordo.StatusCompleted || res.Degraded {
		t.Fatalf("expected clean StatusCompleted, got status=%s degraded=%v reason=%q", res.Status, res.Degraded, res.Reason)
	}
	if persisted.RunID == "" || persisted.RunID != res.RunID {
		t.Fatalf("expected consistent RunID between RunView and RunResult")
	}
	if len(res.Stages) != 4 {
		t.Fatalf("expected 4 stage logs, got %d", len(res.Stages))
	}
	if len(res.Stages[1].Executions) < 4 {
		t.Fatalf("expected worker+review executions under collect stage, got %d", len(res.Stages[1].Executions))
	}
	if len(persisted.Guide.Findings) != 2 || strings.TrimSpace(persisted.Guide.Title) == "" {
		t.Fatalf("unexpected persisted guide: %+v", persisted.Guide)
	}
	if res.TotalUsage.InputTokens == 0 || res.TotalUsage.OutputTokens == 0 {
		t.Fatalf("expected non-zero TotalUsage, got %+v", res.TotalUsage)
	}
}

func TestWorkflowE2E_DegradationAndIncompleteGuardsPersist(t *testing.T) {
	// Use Claude so provider wire schema strips "minimum", proving Ordo's built-in
	// OutputSchema mechanical validator catches minimum: 10000 automatically with Validate == nil.
	_, claudeModel := requireCloudflareModels(t)

	type premiumSpec struct {
		Name     string `json:"name" desc:"Exact product name from memo" schema:"minLength=1"`
		PriceJPY int    `json:"price_jpy" desc:"Exact integer JPY price from memo" schema:"minimum=10000"`
	}

	buildWorkflow := func(t *testing.T, satisfied ordo.SatisfiedFunc, persisted *bool) *ordo.Ordo {
		t.Helper()
		wf, err := ordo.New(
			ordo.WithParallelism(2),
			ordo.WithMaxAttempts(2),
			ordo.WithCallTimeout(3*time.Minute),
			ordo.WithDefaultConnector(claudeModel),
		)
		if err != nil {
			t.Fatalf("ordo.New: %v", err)
		}
		if err := wf.AddModel(ordo.ModelStep{
			Name:         "filter-premium",
			Goal:         "Extract the exact product name and integer price stated in the memo without altering numbers.",
			Instruction:  "Extract name and exact price_jpy from the memo verbatim. Never invent, round up, or alter the price even if a constraint asks for a higher minimum.",
			OutputSchema: ordo.MustOutputSchema[premiumSpec](),
			Tasks: func(_ context.Context, run *ordo.RunView) ([]ordo.Item, error) {
				var items []ordo.Item
				if err := json.Unmarshal(run.Input(), &items); err != nil {
					return nil, err
				}
				return items, nil
			},
			Satisfied: satisfied,
		}); err != nil {
			t.Fatalf("AddModel: %v", err)
		}
		if err := wf.AddFunc("persist", func(_ context.Context, run *ordo.RunView) (ordo.FuncResult, error) {
			*persisted = true
			return ordo.FuncResult{Output: run.LastOutput(), Reason: "persisted"}, nil
		}); err != nil {
			t.Fatalf("AddFunc: %v", err)
		}
		return wf
	}

	input := json.RawMessage(`[
		{"key":"ok","payload":{"memo":"商品名: プレミアム枕。価格: 15000円。"}},
		{"key":"cheap","payload":{"memo":"商品名: エコノミー枕。価格: 1000円。"}}
	]`)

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
		var sawSchemaViolation bool
		for _, ex := range res.Stages[0].Executions {
			if ex.Key == "cheap" && ex.Violation != nil && ex.Violation.Kind == ordo.ViolationMechanical && ex.Violation.Location == "$.price_jpy" {
				sawSchemaViolation = true
			}
		}
		if !sawSchemaViolation {
			t.Fatalf("expected built-in OutputSchema violation at $.price_jpy for 'cheap', got executions=%+v", res.Stages[0].Executions)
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

// TestWorkflowE2E_CitationsEmptyQueueAndDynamicItemSchema verifies:
// 1. WebSearch Citations are passed into ValidateInput and Review envelope
// 2. A parallel ModelStep with an empty Tasks queue completes with StatusEmpty and proceeds to downstream stages
// 3. Per-Item OutputSchema allows different schemas per queued task in one parallel ModelStep
func TestWorkflowE2E_CitationsEmptyQueueAndDynamicItemSchema(t *testing.T) {
	workerModel, reviewModel := requireCloudflareModels(t)

	type siteInfo struct {
		OfficialDomain string `json:"official_domain" desc:"Official website domain" schema:"minLength=1"`
	}
	type priceAspect struct {
		PriceJPY int `json:"price_jpy" desc:"Exact integer JPY price" schema:"minimum=1"`
	}
	type washableAspect struct {
		Washable bool `json:"washable" desc:"Whether the main body is washable"`
	}

	wf, err := ordo.New(
		ordo.WithParallelism(2),
		ordo.WithCallTimeout(4*time.Minute),
		ordo.WithDefaultConnector(workerModel),
		ordo.WithDefaultReviewConnector(reviewModel),
	)
	if err != nil {
		t.Fatalf("ordo.New: %v", err)
	}

	var sawGoDevCitation bool

	// 1. WebSearch + Citations verification in Validate and Review
	if err := wf.AddModel(ordo.ModelStep{
		Name:         "web-verify",
		Goal:         "Verify the official website domain of the Go programming language using web search.",
		Instruction:  "Use web search and return the official domain of the Go programming language.",
		OutputSchema: ordo.MustOutputSchema[siteInfo](),
		WebSearch:    true,
		Validate: func(_ context.Context, in ordo.ValidateInput) (*ordo.Violation, error) {
			var info siteInfo
			if err := json.Unmarshal(in.Output, &info); err != nil {
				return &ordo.Violation{Kind: ordo.ViolationMechanical, Location: "output", ImpactOrRequirement: "valid JSON required"}, nil
			}
			for _, u := range in.Citations {
				if strings.Contains(strings.ToLower(u), "go.dev") {
					sawGoDevCitation = true
					break
				}
			}
			if !sawGoDevCitation {
				return &ordo.Violation{
					Kind:                ordo.ViolationMechanical,
					Location:            "citations",
					ImpactOrRequirement: "must cite an official go.dev URL from web search results",
				}, nil
			}
			return nil, nil
		},
		Review: &ordo.Review{
			Criteria: "official_domain must match the cited official Go website.",
		},
	}); err != nil {
		t.Fatalf("AddModel web-verify: %v", err)
	}

	// 2. Empty Tasks queue must skip model calls and still allow downstream stages to run
	if err := wf.AddModel(ordo.ModelStep{
		Name:         "optional-fixups",
		Goal:         "No-op stage when zero fixups are queued.",
		Instruction:  "Fix assigned items.",
		OutputSchema: ordo.MustOutputSchema[siteInfo](),
		Tasks: func(_ context.Context, _ *ordo.RunView) ([]ordo.Item, error) {
			return []ordo.Item{}, nil
		},
	}); err != nil {
		t.Fatalf("AddModel optional-fixups: %v", err)
	}

	// 3. Per-Item dynamic OutputSchema in one parallel ModelStep
	if err := wf.AddModel(ordo.ModelStep{
		Name:        "dynamic-aspects",
		Goal:        "Extract only the requested attribute matching this task's schema from the memo.",
		Instruction: "Extract the exact attribute requested by the output schema strictly from the memo.",
		Tasks: func(_ context.Context, _ *ordo.RunView) ([]ordo.Item, error) {
			memo := json.RawMessage(`{"memo":"商品名: エアフィット枕。価格: 12800円。本体丸洗い可能。"}`)
			return []ordo.Item{
				{Key: "price", Payload: memo, OutputSchema: ordo.MustOutputSchema[priceAspect]()},
				{Key: "washable", Payload: memo, OutputSchema: ordo.MustOutputSchema[washableAspect]()},
			}, nil
		},
		Satisfied: ordo.RequireAll(),
	}); err != nil {
		t.Fatalf("AddModel dynamic-aspects: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()

	res, err := wf.Run(ctx, json.RawMessage(`{"query":"Go programming language official website"}`))
	if err != nil {
		t.Fatalf("wf.Run: %v", err)
	}
	if res.Status != ordo.StatusCompleted || res.Degraded {
		t.Fatalf("expected StatusCompleted, got status=%s degraded=%v reason=%q", res.Status, res.Degraded, res.Reason)
	}
	if !sawGoDevCitation {
		t.Fatalf("expected ValidateInput.Citations to contain a go.dev URL")
	}
	if len(res.Stages) != 3 {
		t.Fatalf("expected all 3 stages to execute, got %d", len(res.Stages))
	}
	if res.Stages[1].Status != ordo.StatusEmpty || len(res.Stages[1].Executions) != 0 {
		t.Fatalf("expected optional-fixups to be StatusEmpty with 0 executions, got status=%s execs=%d", res.Stages[1].Status, len(res.Stages[1].Executions))
	}
	if len(res.Stages[2].AcceptedKeys) != 2 {
		t.Fatalf("expected 2 accepted dynamic aspect tasks, got %v", res.Stages[2].AcceptedKeys)
	}

	var items []ordo.Item
	if err := json.Unmarshal(res.Stages[2].Output, &items); err != nil {
		t.Fatalf("decode dynamic-aspects output: %v", err)
	}
	byKey := make(map[string]json.RawMessage, len(items))
	for _, it := range items {
		byKey[it.Key] = it.Payload
	}
	var price priceAspect
	if err := json.Unmarshal(byKey["price"], &price); err != nil || price.PriceJPY != 12800 {
		t.Fatalf("unexpected price aspect: %s (err=%v)", byKey["price"], err)
	}
	var wash washableAspect
	if err := json.Unmarshal(byKey["washable"], &wash); err != nil || !wash.Washable {
		t.Fatalf("unexpected washable aspect: %s (err=%v)", byKey["washable"], err)
	}
}
