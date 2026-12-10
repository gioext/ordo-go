package ordo_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gioext/ordo-go"
)

func mustJSON(t *testing.T, v any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal json: %v", err)
	}
	return b
}

func mustNoErr(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func acceptReview(reason string) ordo.Connector {
	return ordo.ConnectorFunc(func(_ context.Context, _ ordo.ModelRequest) (ordo.ModelResponse, error) {
		return ordo.ModelResponse{
			Output:    mustMarshal(ordo.Verdict{Decision: ordo.DecisionAccept, Reason: reason}),
			ModelName: "mock-reviewer",
			Usage:     ordo.TokenUsage{InputTokens: 10, OutputTokens: 5},
		}, nil
	})
}

func mustMarshal(v any) json.RawMessage {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}

func TestStep_PerItemIsolation_Degradation_AndPromptCachePrefix(t *testing.T) {
	var (
		mu             sync.Mutex
		workerCalls    = make(map[string]int)
		systemPrompts  = make(map[string]struct{})
		bInputs        []string
		downstreamKeys []string
		savedRan       bool
		logBuf         bytes.Buffer
		savedRunLog    ordo.WorkflowRun
	)

	workerConn := ordo.ConnectorFunc(func(_ context.Context, req ordo.ModelRequest) (ordo.ModelResponse, error) {
		mu.Lock()
		workerCalls[req.TargetKey]++
		callNum := workerCalls[req.TargetKey]
		systemPrompts[req.SystemPrompt] = struct{}{}
		if req.TargetKey == "B" {
			bInputs = append(bInputs, string(req.Input))
		}
		mu.Unlock()

		switch req.TargetKey {
		case "A":
			return ordo.ModelResponse{
				Output:    json.RawMessage(`{"value":"A-ok"}`),
				ModelName: "worker-v1",
				Usage:     ordo.TokenUsage{InputTokens: 100, OutputTokens: 20},
			}, nil
		case "B":
			if callNum == 1 {
				return ordo.ModelResponse{Output: json.RawMessage(`{"value":"B-bad"}`), Usage: ordo.TokenUsage{InputTokens: 100, OutputTokens: 20}}, nil
			}
			return ordo.ModelResponse{Output: json.RawMessage(`{"value":"B-fixed"}`), Usage: ordo.TokenUsage{InputTokens: 100, OutputTokens: 20}}, nil
		default: // "C" always fails review
			return ordo.ModelResponse{Output: json.RawMessage(`{"value":"C-always-bad"}`), Usage: ordo.TokenUsage{InputTokens: 50, OutputTokens: 10}}, nil
		}
	})

	reviewConn := ordo.ConnectorFunc(func(_ context.Context, req ordo.ModelRequest) (ordo.ModelResponse, error) {
		if strings.Contains(string(req.Input), "-ok") || strings.Contains(string(req.Input), "-fixed") {
			return ordo.ModelResponse{
				Output: mustMarshal(ordo.Verdict{Decision: ordo.DecisionAccept, Reason: "valid output"}),
				Usage:  ordo.TokenUsage{InputTokens: 30, OutputTokens: 10},
			}, nil
		}
		return ordo.ModelResponse{
			Output: mustMarshal(ordo.Verdict{
				Decision: ordo.DecisionRevise,
				Reason:   "misleading value",
				Violation: &ordo.Violation{
					Kind:                ordo.ViolationMisleadsReader,
					Location:            "value",
					ImpactOrRequirement: "Reader would choose the wrong option",
				},
			}),
			Usage: ordo.TokenUsage{InputTokens: 30, OutputTokens: 10},
		}, nil
	})

	wf, err := ordo.New(
		ordo.WithParallelism(3),
		ordo.WithContext(json.RawMessage(`{"domain":"example.com","theme":"pillows"}`)),
		ordo.WithEventSink(ordo.NewJSONLSink(&logBuf)),
		ordo.WithRunLogSink(ordo.RunLogSinkFunc(func(_ context.Context, run ordo.WorkflowRun) error {
			savedRunLog = run
			return nil
		})),
	)
	mustNoErr(t, err)

	mustNoErr(t, wf.AddStep(ordo.Step{
		Name:         "draft",
		Goal:         "produce verified items",
		Connector:    workerConn,
		Instruction:  "Generate one item value.",
		OutputSchema: json.RawMessage(`{"type":"object","properties":{"value":{"type":"string"}},"required":["value"]}`),
		Review: &ordo.Review{
			Connector: reviewConn,
			Criteria:  "Value must not mislead the reader.",
		},
		Satisfied: ordo.RequireAtLeast(2),
	}))

	// Downstream Step receives ONLY Accepted items [A, B] automatically (C is excluded).
	mustNoErr(t, wf.AddStep(ordo.Step{
		Name:        "refine",
		Goal:        "pass through accepted items",
		Connector:   ordo.ConnectorFunc(func(_ context.Context, req ordo.ModelRequest) (ordo.ModelResponse, error) {
			mu.Lock()
			downstreamKeys = append(downstreamKeys, req.TargetKey)
			mu.Unlock()
			return ordo.ModelResponse{Output: json.RawMessage(`{"refined":true}`)}, nil
		}),
		Instruction: "Refine accepted item.",
		Validate: func(_ context.Context, _, _ json.RawMessage, _ []ordo.Image) (*ordo.Violation, error) {
			return nil, nil
		},
	}))

	// Final persistence action reads upstream data via RunFromContext without leaking it to LLMs.
	mustNoErr(t, wf.AddAction("persist", func(ctx context.Context, input json.RawMessage) (ordo.ActionResult, error) {
		savedRan = true
		view, ok := ordo.RunFromContext(ctx)
		if !ok {
			t.Fatalf("expected RunView in context")
		}
		if view.RunID() == "" {
			t.Fatalf("expected non-empty RunID")
		}
		draftItems, ok := view.AcceptedItems("draft")
		if !ok || len(draftItems) != 2 {
			t.Fatalf("expected 2 accepted items from draft stage, got ok=%v len=%d", ok, len(draftItems))
		}
		if !strings.Contains(string(view.SharedContext()), `"pillows"`) {
			t.Fatalf("unexpected shared context: %s", view.SharedContext())
		}
		return ordo.ActionResult{Output: input, Reason: "persisted"}, nil
	}))

	input := mustJSON(t, []ordo.Item{
		{Key: "A", Payload: json.RawMessage(`{"n":1}`)},
		{Key: "B", Payload: json.RawMessage(`{"n":2}`)},
		{Key: "C", Payload: json.RawMessage(`{"n":3}`)},
	})
	run, err := wf.Run(context.Background(), input)
	mustNoErr(t, err)

	if run.Status != ordo.StatusCompleted || !run.Degraded {
		t.Fatalf("expected degraded completion, got status=%s degraded=%v reason=%q", run.Status, run.Degraded, run.Reason)
	}
	if !savedRan {
		t.Fatalf("expected persist action to run")
	}
	if workerCalls["A"] != 1 {
		t.Fatalf("item A must stay accepted without re-execution; calls=%d", workerCalls["A"])
	}
	if workerCalls["B"] != 2 {
		t.Fatalf("item B should succeed on attempt 2; calls=%d", workerCalls["B"])
	}
	if workerCalls["C"] != ordo.DefaultMaxAttempts {
		t.Fatalf("item C should exhaust at %d attempts; calls=%d", ordo.DefaultMaxAttempts, workerCalls["C"])
	}
	// Prompt cache prefix check: all workers & retries in the same stage receive byte-identical SystemPrompt.
	if len(systemPrompts) != 1 {
		t.Fatalf("expected 1 byte-identical system prompt prefix across all parallel items & retries, got %d", len(systemPrompts))
	}
	// Context pollution check: retry input carries only the immediate correction, never WorkflowRun or full history array.
	if len(bInputs) != 2 || strings.Contains(bInputs[0], `"correction"`) || !strings.Contains(bInputs[1], `"correction"`) || strings.Contains(bInputs[1], `"stages"`) {
		t.Fatalf("unexpected B inputs: %#v", bInputs)
	}
	// Downstream stage must only receive A and B.
	if len(downstreamKeys) != 2 {
		t.Fatalf("expected downstream stage to receive only [A, B], got %v", downstreamKeys)
	}
	if len(run.Excluded) != 1 || run.Excluded[0].Key != "C" || run.Excluded[0].Attempts != 3 {
		t.Fatalf("unexpected excluded records: %+v", run.Excluded)
	}
	if run.TotalUsage.InputTokens == 0 || savedRunLog.RunID != run.RunID {
		t.Fatalf("expected total usage and run log sink populated: usage=%+v savedID=%q", run.TotalUsage, savedRunLog.RunID)
	}
	// Verify every JSONL event line is valid JSON.
	lines := strings.Split(strings.TrimSpace(logBuf.String()), "\n")
	if len(lines) < 5 {
		t.Fatalf("expected multiple JSONL log events, got %d", len(lines))
	}
	for i, line := range lines {
		if !json.Valid([]byte(line)) {
			t.Fatalf("invalid JSONL at line %d: %s", i, line)
		}
	}
}

func TestStep_MechanicalFirst_DeclineImmediate_AndIncompleteBlocksSave(t *testing.T) {
	t.Run("mechanical violation skips LLM review and retries", func(t *testing.T) {
		var workerCalls, reviewCalls int
		wf, err := ordo.New()
		mustNoErr(t, err)
		mustNoErr(t, wf.AddStep(ordo.Step{
			Name:        "check-first",
			Goal:        "valid number",
			Instruction: "Return count >= 10.",
			Connector: ordo.ConnectorFunc(func(_ context.Context, req ordo.ModelRequest) (ordo.ModelResponse, error) {
				workerCalls++
				if workerCalls == 1 {
					return ordo.ModelResponse{Output: json.RawMessage(`{"count":1}`)}, nil
				}
				return ordo.ModelResponse{Output: json.RawMessage(`{"count":12}`)}, nil
			}),
			Validate: func(_ context.Context, _, out json.RawMessage, _ []ordo.Image) (*ordo.Violation, error) {
				var v struct{ Count int }
				_ = json.Unmarshal(out, &v)
				if v.Count < 10 {
					return &ordo.Violation{
						Kind:                ordo.ViolationMechanical,
						Location:            "count",
						ImpactOrRequirement: "count must be >= 10",
					}, nil
				}
				return nil, nil
			},
			Review: &ordo.Review{
				Connector: ordo.ConnectorFunc(func(_ context.Context, _ ordo.ModelRequest) (ordo.ModelResponse, error) {
					reviewCalls++
					return ordo.ModelResponse{Output: mustMarshal(ordo.Verdict{Decision: ordo.DecisionAccept, Reason: "ok"})}, nil
				}),
				Criteria: "valid",
			},
		}))

		run, err := wf.Run(context.Background(), json.RawMessage(`{"seed":1}`))
		mustNoErr(t, err)
		if run.Status != ordo.StatusCompleted || workerCalls != 2 || reviewCalls != 1 {
			t.Fatalf("expected mechanical check to bypass review on attempt 1: status=%s worker=%d review=%d", run.Status, workerCalls, reviewCalls)
		}
	})

	t.Run("decline finishes immediately without retrying", func(t *testing.T) {
		var calls int
		wf, err := ordo.New()
		mustNoErr(t, err)
		mustNoErr(t, wf.AddStep(ordo.Step{
			Name:        "admit",
			Goal:        "admit eligible items",
			Instruction: "Assess item.",
			Connector: ordo.ConnectorFunc(func(_ context.Context, _ ordo.ModelRequest) (ordo.ModelResponse, error) {
				calls++
				return ordo.ModelResponse{Output: json.RawMessage(`{"candidate":"x"}`)}, nil
			}),
			Review: &ordo.Review{
				Connector: ordo.ConnectorFunc(func(_ context.Context, _ ordo.ModelRequest) (ordo.ModelResponse, error) {
					return ordo.ModelResponse{Output: mustMarshal(ordo.Verdict{Decision: ordo.DecisionDecline, Reason: "out of scope"})}, nil
				}),
				Criteria:     "must be in scope",
				AllowDecline: true,
			},
			Satisfied: ordo.RequireAll(), // declined is not excluded
		}))

		run, err := wf.Run(context.Background(), mustJSON(t, []ordo.Item{{Key: "k1", Payload: json.RawMessage(`{}`)}}))
		mustNoErr(t, err)
		if run.Status != ordo.StatusCompleted || calls != 1 || string(run.Output) != "[]" {
			t.Fatalf("expected decline in 1 attempt with empty accepted list: status=%s calls=%d out=%s", run.Status, calls, run.Output)
		}
	})

	t.Run("RequireAll failure marks StatusIncomplete and skips save Action", func(t *testing.T) {
		saveRan := false
		wf, err := ordo.New(ordo.WithMaxAttempts(2))
		mustNoErr(t, err)
		mustNoErr(t, wf.AddStep(ordo.Step{
			Name:        "strict",
			Goal:        "all must pass",
			Instruction: "Do work.",
			Connector: ordo.ConnectorFunc(func(_ context.Context, req ordo.ModelRequest) (ordo.ModelResponse, error) {
				if req.TargetKey == "bad" {
					return ordo.ModelResponse{Output: json.RawMessage(`{"ok":false}`)}, nil
				}
				return ordo.ModelResponse{Output: json.RawMessage(`{"ok":true}`)}, nil
			}),
			Validate: func(_ context.Context, _, out json.RawMessage, _ []ordo.Image) (*ordo.Violation, error) {
				if strings.Contains(string(out), "false") {
					return &ordo.Violation{Kind: ordo.ViolationExplicitRequirement, Location: "ok", ImpactOrRequirement: "must be true"}, nil
				}
				return nil, nil
			},
			Satisfied: ordo.RequireAll(),
		}))
		mustNoErr(t, wf.AddAction("save", func(_ context.Context, input json.RawMessage) (ordo.ActionResult, error) {
			saveRan = true
			return ordo.ActionResult{Output: input}, nil
		}))

		run, err := wf.Run(context.Background(), mustJSON(t, []ordo.Item{
			{Key: "good", Payload: json.RawMessage(`{}`)},
			{Key: "bad", Payload: json.RawMessage(`{}`)},
		}))
		mustNoErr(t, err)
		if run.Status != ordo.StatusIncomplete || saveRan {
			t.Fatalf("expected StatusIncomplete without running save: status=%s saveRan=%v", run.Status, saveRan)
		}
	})
}

func TestErrorScopeSeparation_ItemErrorsSkip_FatalAbortsImmediately(t *testing.T) {
	t.Run("item-level error, timeout, and malformed verdict skip only that item", func(t *testing.T) {
		wf, err := ordo.New(
			ordo.WithMaxAttempts(2),
			ordo.WithCallTimeout(40*time.Millisecond),
		)
		mustNoErr(t, err)
		mustNoErr(t, wf.AddStep(ordo.Step{
			Name:        "resilient",
			Goal:        "collect usable results",
			Instruction: "Fetch item.",
			Connector: ordo.ConnectorFunc(func(ctx context.Context, req ordo.ModelRequest) (ordo.ModelResponse, error) {
				switch req.TargetKey {
				case "ok":
					return ordo.ModelResponse{Output: json.RawMessage(`{"status":"good"}`)}, nil
				case "timeout":
					select {
					case <-ctx.Done():
						return ordo.ModelResponse{}, ctx.Err()
					case <-time.After(200 * time.Millisecond):
						return ordo.ModelResponse{Output: json.RawMessage(`{}`)}, nil
					}
				case "err404":
					return ordo.ModelResponse{}, errors.New("HTTP 404 not found")
				default: // bad-verdict item returns valid output, reviewer returns malformed verdict
					return ordo.ModelResponse{Output: json.RawMessage(`{"status":"maybe"}`)}, nil
				}
			}),
			Review: &ordo.Review{
				Connector: ordo.ConnectorFunc(func(_ context.Context, req ordo.ModelRequest) (ordo.ModelResponse, error) {
					if req.TargetKey == "bad-verdict" {
						// Missing location violates verdict contract -> treated as item-level error, not fatal crash.
						return ordo.ModelResponse{Output: json.RawMessage(`{"decision":"revise","reason":"bad","violation":{"kind":"misleads_reader","location":"","impact_or_requirement":"x"}}`)}, nil
					}
					return ordo.ModelResponse{Output: mustMarshal(ordo.Verdict{Decision: ordo.DecisionAccept, Reason: "ok"})}, nil
				}),
				Criteria: "valid",
			},
			Satisfied: ordo.RequireAtLeast(1),
		}))

		run, err := wf.Run(context.Background(), mustJSON(t, []ordo.Item{
			{Key: "ok", Payload: json.RawMessage(`{}`)},
			{Key: "timeout", Payload: json.RawMessage(`{}`)},
			{Key: "err404", Payload: json.RawMessage(`{}`)},
			{Key: "bad-verdict", Payload: json.RawMessage(`{}`)},
		}))
		mustNoErr(t, err)
		if run.Status != ordo.StatusCompleted || !run.Degraded {
			t.Fatalf("expected degraded completion when 1 item succeeds: status=%s degraded=%v", run.Status, run.Degraded)
		}
		if len(run.Excluded) != 3 {
			t.Fatalf("expected 3 skipped items, got %d (%+v)", len(run.Excluded), run.Excluded)
		}
	})

	t.Run("ordo.Fatal aborts entire pool immediately and skips save", func(t *testing.T) {
		authErr := errors.New("HTTP 401 invalid API key")
		saveRan := false
		var canceledSiblings atomic.Int32

		wf, err := ordo.New(ordo.WithParallelism(4))
		mustNoErr(t, err)
		mustNoErr(t, wf.AddStep(ordo.Step{
			Name:        "fatal-check",
			Goal:        "test fatal stop",
			Instruction: "Run.",
			Connector: ordo.ConnectorFunc(func(ctx context.Context, req ordo.ModelRequest) (ordo.ModelResponse, error) {
				if req.TargetKey == "k1" {
					return ordo.ModelResponse{}, ordo.Fatal(authErr)
				}
				<-ctx.Done()
				canceledSiblings.Add(1)
				return ordo.ModelResponse{}, ctx.Err()
			}),
			Validate: func(_ context.Context, _, _ json.RawMessage, _ []ordo.Image) (*ordo.Violation, error) {
				return nil, nil
			},
		}))
		mustNoErr(t, wf.AddAction("save", func(_ context.Context, in json.RawMessage) (ordo.ActionResult, error) {
			saveRan = true
			return ordo.ActionResult{Output: in}, nil
		}))

		run, err := wf.Run(context.Background(), mustJSON(t, []ordo.Item{
			{Key: "k1", Payload: json.RawMessage(`{}`)},
			{Key: "k2", Payload: json.RawMessage(`{}`)},
		}))
		if !errors.Is(err, authErr) || !ordo.IsFatal(err) {
			t.Fatalf("expected fatal auth error, got %v", err)
		}
		if run.Status != ordo.StatusError || saveRan {
			t.Fatalf("expected StatusError and save skipped: status=%s saveRan=%v", run.Status, saveRan)
		}
		if canceledSiblings.Load() != 1 {
			t.Fatalf("expected sibling worker to be canceled immediately")
		}
	})
}

func TestExplore_MultiStage_CarryOverAttempts_DuplicateReject_AndDenominatorPrinciple(t *testing.T) {
	t.Run("multi-stage explore keeps initial accepted items, adds supplement, and enforces denominator principle on supplement wipeout", func(t *testing.T) {
		var (
			covRound int
			mu       sync.Mutex
			inFlight atomic.Int32
			maxConc  atomic.Int32
		)

		wf, err := ordo.New(ordo.WithParallelism(2), ordo.WithMaxAttempts(2))
		mustNoErr(t, err)

		mustNoErr(t, wf.AddExplore(ordo.Explore{
			Name:      "discover",
			Goal:      "collect buyer questions",
			MaxRounds: 3, // total 3 rounds: initial + 2 supplements (no artificial cap at 2)
			Build: func(b *ordo.ExploreBuilder) error {
				if err := b.AddStep(ordo.Step{
					Name:        "search",
					Goal:        "search consultations",
					Instruction: "Find consultations.",
					Connector: ordo.ConnectorFunc(func(_ context.Context, req ordo.ModelRequest) (ordo.ModelResponse, error) {
						cur := inFlight.Add(1)
						for {
							prev := maxConc.Load()
							if cur <= prev || maxConc.CompareAndSwap(prev, cur) {
								break
							}
						}
						time.Sleep(10 * time.Millisecond)
						inFlight.Add(-1)

						if req.TargetKey == "gap-wipeout" {
							// Round 2 supplement fails completely; initial accepted items must still satisfy denominator!
							return ordo.ModelResponse{}, errors.New("transient 504 timeout")
						}
						return ordo.ModelResponse{Output: mustJSON(t, map[string]any{"found": req.TargetKey})}, nil
					}),
					Validate: func(_ context.Context, _, _ json.RawMessage, _ []ordo.Image) (*ordo.Violation, error) {
						return nil, nil
					},
				}); err != nil {
					return err
				}
				return b.AddAction("tag", func(_ context.Context, input json.RawMessage) (ordo.ActionResult, error) {
					return ordo.ActionResult{Output: input}, nil
				})
			},
			Coverage: ordo.Coverage{
				Connector: ordo.ConnectorFunc(func(_ context.Context, _ ordo.ModelRequest) (ordo.ModelResponse, error) {
					mu.Lock()
					covRound++
					r := covRound
					mu.Unlock()
					switch r {
					case 1:
						// First coverage check asks for one valid new axis.
						return ordo.ModelResponse{
							Output: mustMarshal(ordo.CoverageVerdict{
								Sufficient: false,
								Reason:     "missing durability axis",
								Gaps: []ordo.CoverageGap{
									{
										MissingAxis:         "durability",
										ImpactOrRequirement: "changes recommendation for long-term buyers",
										Task:                ordo.Item{Key: "scope-durability", Payload: json.RawMessage(`{"axis":"durability"}`)},
									},
								},
							}),
						}, nil
					default:
						// Second check returns a gap that will fail in round 2 -> tests denominator principle.
						return ordo.ModelResponse{
							Output: mustMarshal(ordo.CoverageVerdict{
								Sufficient: false,
								Reason:     "missing edge axis",
								Gaps: []ordo.CoverageGap{
									{
										MissingAxis:         "edge",
										ImpactOrRequirement: "edge constraint",
										Task:                ordo.Item{Key: "gap-wipeout", Payload: json.RawMessage(`{"axis":"edge"}`)},
									},
								},
							}),
						}, nil
					}
				}),
				Criteria: "Check for fatal missing buyer axes.",
			},
			Satisfied: ordo.RequireKeys("scope-initial", "scope-durability"),
		}))

		run, err := wf.Run(context.Background(), mustJSON(t, []ordo.Item{
			{Key: "scope-initial", Payload: json.RawMessage(`{"axis":"price"}`)},
		}))
		mustNoErr(t, err)
		if run.Status != ordo.StatusCompleted || !run.Degraded {
			t.Fatalf("expected degraded completion preserving initial+round1 items despite round2 wipeout: status=%s degraded=%v reason=%q", run.Status, run.Degraded, run.Reason)
		}
		if maxConc.Load() > 2 {
			t.Fatalf("concurrency exceeded shared parallelism limit 2: got %d", maxConc.Load())
		}
		if len(run.Stages) != 1 || len(run.Stages[0].Rounds) != 3 {
			t.Fatalf("expected 3 explore rounds (initial + 2 supplements), got %+v", run.Stages)
		}
	})

	t.Run("AllowRevisit carries over attempt budget across initial and supplement rounds", func(t *testing.T) {
		var attemptsByKey atomic.Int32
		covCalled := false

		wf, err := ordo.New(ordo.WithMaxAttempts(3))
		mustNoErr(t, err)
		mustNoErr(t, wf.AddExplore(ordo.Explore{
			Name:         "extract",
			Goal:         "extract specs",
			MaxRounds:    2, // total 2 rounds: initial + 1 supplement
			AllowRevisit: true,
			Build: func(b *ordo.ExploreBuilder) error {
				return b.AddStep(ordo.Step{
					Name:        "aspect",
					Goal:        "extract one aspect",
					Instruction: "Extract price.",
					Connector: ordo.ConnectorFunc(func(_ context.Context, req ordo.ModelRequest) (ordo.ModelResponse, error) {
						n := attemptsByKey.Add(1)
						// Succeed on attempt 2 in round 0 (using 2 of 3 attempts), then fail on attempt 3 in round 1.
						if n == 2 {
							return ordo.ModelResponse{Output: json.RawMessage(`{"price":100}`)}, nil
						}
						return ordo.ModelResponse{Output: json.RawMessage(`{"price":0}`)}, nil
					}),
					Validate: func(_ context.Context, _, out json.RawMessage, _ []ordo.Image) (*ordo.Violation, error) {
						if strings.Contains(string(out), `:0`) {
							return &ordo.Violation{Kind: ordo.ViolationMechanical, Location: "price", ImpactOrRequirement: "must be > 0"}, nil
						}
						return nil, nil
					},
				})
			},
			Coverage: ordo.Coverage{
				Connector: ordo.ConnectorFunc(func(_ context.Context, _ ordo.ModelRequest) (ordo.ModelResponse, error) {
					if !covCalled {
						covCalled = true
						return ordo.ModelResponse{
							Output: mustMarshal(ordo.CoverageVerdict{
								Sufficient: false,
								Reason:     "recheck item1",
								Gaps: []ordo.CoverageGap{
									{
										MissingAxis:         "price_detail",
										ImpactOrRequirement: "missing tax detail",
										Task:                ordo.Item{Key: "item1", Payload: json.RawMessage(`{"recheck":true}`)},
									},
								},
							}),
						}, nil
					}
					return ordo.ModelResponse{Output: mustMarshal(ordo.CoverageVerdict{Sufficient: true, Reason: "done"})}, nil
				}),
				Criteria: "check gaps",
			},
			Satisfied: ordo.RequireAtLeast(1),
		}))

		run, err := wf.Run(context.Background(), mustJSON(t, []ordo.Item{{Key: "item1", Payload: json.RawMessage(`{}`)}}))
		mustNoErr(t, err)
		if attemptsByKey.Load() != 3 {
			t.Fatalf("expected exactly 3 total attempts carried over across rounds, got %d", attemptsByKey.Load())
		}
		if run.Status != ordo.StatusCompleted {
			t.Fatalf("expected prior accepted item1 to remain valid under denominator principle, got status=%s", run.Status)
		}
	})

	t.Run("AllowRevisit=false rejects duplicate scope keys from coverage", func(t *testing.T) {
		var covAttempts int
		wf, err := ordo.New(ordo.WithMaxAttempts(2))
		mustNoErr(t, err)
		mustNoErr(t, wf.AddExplore(ordo.Explore{
			Name:      "no-dup",
			Goal:      "unique scopes",
			MaxRounds: 2, // initial + 1 supplement attempt
			Build: func(b *ordo.ExploreBuilder) error {
				return b.AddStep(ordo.Step{
					Name:        "work",
					Goal:        "do work",
					Instruction: "Work.",
					Connector: ordo.ConnectorFunc(func(_ context.Context, _ ordo.ModelRequest) (ordo.ModelResponse, error) {
						return ordo.ModelResponse{Output: json.RawMessage(`{"ok":true}`)}, nil
					}),
					Validate: func(_ context.Context, _, _ json.RawMessage, _ []ordo.Image) (*ordo.Violation, error) {
						return nil, nil
					},
				})
			},
			Coverage: ordo.Coverage{
				Connector: ordo.ConnectorFunc(func(_ context.Context, _ ordo.ModelRequest) (ordo.ModelResponse, error) {
					covAttempts++
					// Repeatedly tries to reissue "s1" -> rejected and capped cleanly without crashing initial result.
					return ordo.ModelResponse{
						Output: mustMarshal(ordo.CoverageVerdict{
							Sufficient: false,
							Reason:     "reissue",
							Gaps: []ordo.CoverageGap{
								{MissingAxis: "a", ImpactOrRequirement: "b", Task: ordo.Item{Key: "s1", Payload: json.RawMessage(`{}`)}},
							},
						}),
					}, nil
				}),
				Criteria: "no dup",
			},
			Satisfied: ordo.RequireAtLeast(1),
		}))

		run, err := wf.Run(context.Background(), mustJSON(t, []ordo.Item{{Key: "s1", Payload: json.RawMessage(`{}`)}}))
		mustNoErr(t, err)
		if covAttempts != 2 || run.Status != ordo.StatusCompleted {
			t.Fatalf("expected duplicate scope to be retried up to maxAttempts and fall back to accepted items: covAttempts=%d status=%s", covAttempts, run.Status)
		}
		if !strings.Contains(run.Stages[0].Rounds[0].CoverageError, "duplicate") {
			t.Fatalf("expected duplicate scope error recorded in round log, got %q", run.Stages[0].Rounds[0].CoverageError)
		}
	})
}

func TestFinalize_SinglePassMechanicalOnly_AndRegistrationGuards(t *testing.T) {
	t.Run("failed mechanical check stops without retry and skips save Action", func(t *testing.T) {
		polishCalls := 0
		saveRan := false

		wf, err := ordo.New()
		mustNoErr(t, err)
		mustNoErr(t, wf.AddFinalize(ordo.Finalize{
			Name:        "polish",
			Goal:        "light polish",
			Instruction: "Polish prose.",
			Connector: ordo.ConnectorFunc(func(_ context.Context, _ ordo.ModelRequest) (ordo.ModelResponse, error) {
				polishCalls++
				return ordo.ModelResponse{Output: json.RawMessage(`{"text":"bad table"}`)}, nil
			}),
			Validate: func(_ context.Context, _, _ json.RawMessage, _ []ordo.Image) (*ordo.Violation, error) {
				return &ordo.Violation{
					Kind:                ordo.ViolationMechanical,
					Location:            "table",
					ImpactOrRequirement: "exceeds 3 columns",
				}, nil
			},
		}))
		mustNoErr(t, wf.AddAction("save", func(_ context.Context, in json.RawMessage) (ordo.ActionResult, error) {
			saveRan = true
			return ordo.ActionResult{Output: in}, nil
		}))

		run, err := wf.Run(context.Background(), json.RawMessage(`{"text":"draft"}`))
		mustNoErr(t, err)
		if run.Status != ordo.StatusIncomplete || polishCalls != 1 || saveRan {
			t.Fatalf("expected 1 polish pass, StatusIncomplete, no save: status=%s calls=%d saveRan=%v", run.Status, polishCalls, saveRan)
		}
	})

	t.Run("cannot register Step, Explore, or second Finalize after Finalize; Action is allowed", func(t *testing.T) {
		dummy := ordo.ConnectorFunc(func(_ context.Context, _ ordo.ModelRequest) (ordo.ModelResponse, error) {
			return ordo.ModelResponse{Output: json.RawMessage(`{}`)}, nil
		})
		wf, err := ordo.New(ordo.WithDefaultConnector(dummy), ordo.WithDefaultReviewConnector(acceptReview("ok")))
		mustNoErr(t, err)
		mustNoErr(t, wf.AddFinalize(ordo.Finalize{
			Name:        "fin",
			Goal:        "polish",
			Instruction: "polish",
			Validate:    func(_ context.Context, _, _ json.RawMessage, _ []ordo.Image) (*ordo.Violation, error) { return nil, nil },
		}))

		if err := wf.AddStep(ordo.Step{
			Name:        "after-step",
			Goal:        "g",
			Instruction: "i",
			Validate:    func(_ context.Context, _, _ json.RawMessage, _ []ordo.Image) (*ordo.Violation, error) { return nil, nil },
		}); !errors.Is(err, ordo.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig adding Step after Finalize, got %v", err)
		}

		if err := wf.AddExplore(ordo.Explore{
			Name: "after-explore",
			Goal: "g",
			Build: func(b *ordo.ExploreBuilder) error {
				return b.AddAction("a", func(_ context.Context, in json.RawMessage) (ordo.ActionResult, error) {
					return ordo.ActionResult{Output: in}, nil
				})
			},
			Coverage: ordo.Coverage{Criteria: "c"},
		}); !errors.Is(err, ordo.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig adding Explore after Finalize, got %v", err)
		}

		if err := wf.AddFinalize(ordo.Finalize{
			Name:        "fin2",
			Goal:        "g",
			Instruction: "i",
			Validate:    func(_ context.Context, _, _ json.RawMessage, _ []ordo.Image) (*ordo.Violation, error) { return nil, nil },
		}); !errors.Is(err, ordo.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig adding second Finalize, got %v", err)
		}

		mustNoErr(t, wf.AddAction("save", func(_ context.Context, in json.RawMessage) (ordo.ActionResult, error) {
			return ordo.ActionResult{Output: in}, nil
		}))
	})
}

func TestImageStep_PassesGeneratedImageToValidateAndReviewWithoutBloatingLog(t *testing.T) {
	fakePNG := []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n', 1, 2, 3, 4}
	var (
		validateSawImage bool
		reviewSawImage   bool
		actionSawImage   bool
	)

	wf, err := ordo.New()
	mustNoErr(t, err)
	mustNoErr(t, wf.AddStep(ordo.Step{
		Name:        "hero-image",
		Goal:        "generate 16:9 hero image",
		Instruction: "Draw hero.",
		AspectRatio: ordo.AspectRatio16x9,
		Connector: ordo.ConnectorFunc(func(_ context.Context, _ ordo.ModelRequest) (ordo.ModelResponse, error) {
			return ordo.ModelResponse{
				Output: json.RawMessage(`{"mime_type":"image/png","width":1536,"height":864,"size_bytes":12}`),
				Images: []ordo.Image{{MIMEType: "image/png", Data: fakePNG}},
			}, nil
		}),
		Validate: func(_ context.Context, _, _ json.RawMessage, imgs []ordo.Image) (*ordo.Violation, error) {
			validateSawImage = len(imgs) == 1 && bytes.Equal(imgs[0].Data, fakePNG)
			return nil, nil
		},
		Review: &ordo.Review{
			Connector: ordo.ConnectorFunc(func(_ context.Context, req ordo.ModelRequest) (ordo.ModelResponse, error) {
				reviewSawImage = len(req.Images) == 1 && bytes.Equal(req.Images[0].Data, fakePNG)
				return ordo.ModelResponse{Output: mustMarshal(ordo.Verdict{Decision: ordo.DecisionAccept, Reason: "clean artwork"})}, nil
			}),
			Criteria: "No product names in image.",
		},
	}))
	mustNoErr(t, wf.AddAction("upload", func(ctx context.Context, in json.RawMessage) (ordo.ActionResult, error) {
		view, _ := ordo.RunFromContext(ctx)
		imgs, ok := view.StageImages("hero-image")
		actionSawImage = ok && len(imgs["hero-image"]) == 1 && bytes.Equal(imgs["hero-image"][0].Data, fakePNG)
		return ordo.ActionResult{Output: in}, nil
	}))

	run, err := wf.Run(context.Background(), json.RawMessage(`{"title":"Best Pillows"}`))
	mustNoErr(t, err)
	if run.Status != ordo.StatusCompleted || !validateSawImage || !reviewSawImage || !actionSawImage {
		t.Fatalf("expected image propagation across validate/review/action: status=%s val=%v rev=%v act=%v", run.Status, validateSawImage, reviewSawImage, actionSawImage)
	}
	logJSON := mustJSON(t, run)
	if !strings.Contains(string(logJSON), `"width":1536`) {
		t.Fatalf("expected lightweight metadata in WorkflowRun log: %s", logJSON)
	}
}

func TestEmptyInput_EarlyExit_AndConfigValidation(t *testing.T) {
	t.Run("empty array input returns StatusEmpty", func(t *testing.T) {
		wf, err := ordo.New()
		mustNoErr(t, err)
		mustNoErr(t, wf.AddStep(ordo.Step{
			Name:        "s1",
			Goal:        "g",
			Instruction: "i",
			Connector:   ordo.ConnectorFunc(func(_ context.Context, _ ordo.ModelRequest) (ordo.ModelResponse, error) { t.Fatal("should not call"); return ordo.ModelResponse{}, nil }),
			Validate:    func(_ context.Context, _, _ json.RawMessage, _ []ordo.Image) (*ordo.Violation, error) { return nil, nil },
		}))
		run, err := wf.Run(context.Background(), json.RawMessage(`[]`))
		mustNoErr(t, err)
		if run.Status != ordo.StatusEmpty {
			t.Fatalf("expected StatusEmpty, got %s", run.Status)
		}
	})

	t.Run("Action early exit skips downstream stages", func(t *testing.T) {
		downstreamRan := false
		wf, err := ordo.New()
		mustNoErr(t, err)
		mustNoErr(t, wf.AddAction("diff-check", func(_ context.Context, in json.RawMessage) (ordo.ActionResult, error) {
			return ordo.ActionResult{Output: in, Done: true, Status: ordo.StatusCompleted, Reason: "no material diff"}, nil
		}))
		mustNoErr(t, wf.AddAction("save", func(_ context.Context, in json.RawMessage) (ordo.ActionResult, error) {
			downstreamRan = true
			return ordo.ActionResult{Output: in}, nil
		}))
		run, err := wf.Run(context.Background(), json.RawMessage(`{"unchanged":true}`))
		mustNoErr(t, err)
		if run.Status != ordo.StatusCompleted || downstreamRan || run.Reason != "no material diff" {
			t.Fatalf("unexpected early exit: status=%s downstream=%v reason=%q", run.Status, downstreamRan, run.Reason)
		}
	})

	t.Run("invalid configurations fail fast", func(t *testing.T) {
		if _, err := ordo.New(ordo.WithParallelism(-1)); !errors.Is(err, ordo.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig for negative parallelism, got %v", err)
		}
		if _, err := ordo.New(ordo.WithMaxAttempts(-1)); !errors.Is(err, ordo.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig for negative maxAttempts, got %v", err)
		}
		if _, err := ordo.New(ordo.WithDefaultExploreMaxRounds(-1)); !errors.Is(err, ordo.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig for negative explore rounds, got %v", err)
		}
		if _, err := ordo.New(ordo.WithCallTimeout(-1)); !errors.Is(err, ordo.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig for negative call timeout, got %v", err)
		}
		wf, _ := ordo.New()
		if _, err := wf.Run(context.Background(), json.RawMessage(`{}`)); !errors.Is(err, ordo.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig for zero stages, got %v", err)
		}
		if err := wf.AddExplore(ordo.Explore{
			Name:      "neg-rounds",
			Goal:      "g",
			MaxRounds: -1,
			Build: func(b *ordo.ExploreBuilder) error {
				return b.AddAction("a", func(_ context.Context, in json.RawMessage) (ordo.ActionResult, error) {
					return ordo.ActionResult{Output: in}, nil
				})
			},
			Coverage: ordo.Coverage{Connector: acceptReview("ok"), Criteria: "c"},
		}); !errors.Is(err, ordo.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig for negative Explore MaxRounds, got %v", err)
		}
	})

	t.Run("thinking default defers to connector and Worker/Review have independent CallTimeouts", func(t *testing.T) {
		var gotWorkerThinking, gotReviewThinking ordo.ThinkingLevel
		wf, err := ordo.New(ordo.WithCallTimeout(50 * time.Millisecond))
		mustNoErr(t, err)
		mustNoErr(t, wf.AddStep(ordo.Step{
			Name:        "independent-timeout",
			Goal:        "check thinking and per-call timeout",
			Instruction: "Run.",
			Connector: ordo.ConnectorFunc(func(_ context.Context, req ordo.ModelRequest) (ordo.ModelResponse, error) {
				gotWorkerThinking = req.Thinking
				time.Sleep(30 * time.Millisecond)
				return ordo.ModelResponse{Output: json.RawMessage(`{"ok":true}`)}, nil
			}),
			Review: &ordo.Review{
				Connector: ordo.ConnectorFunc(func(_ context.Context, req ordo.ModelRequest) (ordo.ModelResponse, error) {
					gotReviewThinking = req.Thinking
					time.Sleep(30 * time.Millisecond) // 30ms + 30ms > 50ms, must still pass because each call has its own 50ms budget
					return ordo.ModelResponse{Output: mustMarshal(ordo.Verdict{Decision: ordo.DecisionAccept, Reason: "ok"})}, nil
				}),
				Criteria: "ok",
			},
		}))
		run, err := wf.Run(context.Background(), json.RawMessage(`{}`))
		mustNoErr(t, err)
		if run.Status != ordo.StatusCompleted {
			t.Fatalf("expected independent call timeouts to succeed, got status=%s reason=%q", run.Status, run.Reason)
		}
		if gotWorkerThinking != ordo.ThinkingDefault || gotReviewThinking != ordo.ThinkingDefault {
			t.Fatalf("expected unset thinking to defer to connector (empty), got worker=%q review=%q", gotWorkerThinking, gotReviewThinking)
		}
	})

	t.Run("custom thinking level override", func(t *testing.T) {
		var gotWorkerThinking, gotReviewThinking ordo.ThinkingLevel
		wf, err := ordo.New(ordo.WithDefaultThinking(ordo.ThinkingLow, ordo.ThinkingHigh))
		mustNoErr(t, err)
		mustNoErr(t, wf.AddStep(ordo.Step{
			Name:        "think",
			Goal:        "check thinking",
			Instruction: "Run.",
			Connector: ordo.ConnectorFunc(func(_ context.Context, req ordo.ModelRequest) (ordo.ModelResponse, error) {
				gotWorkerThinking = req.Thinking
				return ordo.ModelResponse{Output: json.RawMessage(`{"ok":true}`)}, nil
			}),
			Review: &ordo.Review{
				Connector: ordo.ConnectorFunc(func(_ context.Context, req ordo.ModelRequest) (ordo.ModelResponse, error) {
					gotReviewThinking = req.Thinking
					return ordo.ModelResponse{Output: mustMarshal(ordo.Verdict{Decision: ordo.DecisionAccept, Reason: "ok"})}, nil
				}),
				Criteria: "ok",
			},
		}))
		run, err := wf.Run(context.Background(), json.RawMessage(`{}`))
		mustNoErr(t, err)
		if run.Status != ordo.StatusCompleted || gotWorkerThinking != ordo.ThinkingLow || gotReviewThinking != ordo.ThinkingHigh {
			t.Fatalf("unexpected thinking levels: worker=%q review=%q", gotWorkerThinking, gotReviewThinking)
		}
	})
}

func TestSelectInput_CrossStageReferenceWithoutPassingFullWorkflowRunToLLM(t *testing.T) {
	var seenInput string
	wf, err := ordo.New()
	mustNoErr(t, err)
	mustNoErr(t, wf.AddAction("stage-a", func(_ context.Context, _ json.RawMessage) (ordo.ActionResult, error) {
		return ordo.ActionResult{Output: json.RawMessage(`{"criteria":["height","washable"]}`)}, nil
	}))
	mustNoErr(t, wf.AddAction("stage-b", func(_ context.Context, _ json.RawMessage) (ordo.ActionResult, error) {
		return ordo.ActionResult{Output: json.RawMessage(`{"selected_id":42}`)}, nil
	}))
	mustNoErr(t, wf.AddStep(ordo.Step{
		Name:        "stage-c",
		Goal:        "combine only needed upstream fields",
		Instruction: "Draft recommendation.",
		SelectInput: func(ctx context.Context, prev json.RawMessage) (json.RawMessage, error) {
			view, ok := ordo.RunFromContext(ctx)
			if !ok {
				return nil, fmt.Errorf("missing RunView")
			}
			aOut, ok := view.StageOutput("stage-a")
			if !ok {
				return nil, fmt.Errorf("missing stage-a output")
			}
			return json.Marshal(map[string]json.RawMessage{
				"from_a": aOut,
				"from_b": prev,
			})
		},
		Connector: ordo.ConnectorFunc(func(_ context.Context, req ordo.ModelRequest) (ordo.ModelResponse, error) {
			seenInput = string(req.Input)
			return ordo.ModelResponse{Output: json.RawMessage(`{"done":true}`)}, nil
		}),
		Validate: func(_ context.Context, _, _ json.RawMessage, _ []ordo.Image) (*ordo.Violation, error) {
			return nil, nil
		},
	}))

	run, err := wf.Run(context.Background(), json.RawMessage(`{}`))
	mustNoErr(t, err)
	if run.Status != ordo.StatusCompleted {
		t.Fatalf("expected completed, got %s", run.Status)
	}
	if !strings.Contains(seenInput, `"washable"`) || !strings.Contains(seenInput, `"selected_id":42`) || strings.Contains(seenInput, `"run_id"`) {
		t.Fatalf("expected only selected upstream fields without WorkflowRun metadata: %s", seenInput)
	}
}
