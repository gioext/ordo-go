package ordo_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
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

func mustAdd(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("add stage: %v", err)
	}
}

func TestWorkflowE2E_WithoutWorkflowEval(t *testing.T) {
	type seed struct {
		Count int `json:"count"`
	}
	type persisted struct {
		Values []int `json:"values"`
		Saved  bool  `json:"saved"`
	}

	const (
		itemCount   = 24
		parallelism = 4
	)

	var (
		inFlight    atomic.Int32
		maxInFlight atomic.Int32
	)

	o, err := ordo.NewOrdo(ordo.WithParallelism(parallelism))
	if err != nil {
		t.Fatalf("NewOrdo: %v", err)
	}

	// Stage 1: object input -> JSON array output.
	mustAdd(t, o.AddStage(
		"expand",
		"expand count into array of integers",
		ordo.WorkerFunc(func(_ context.Context, input json.RawMessage, _ *ordo.Feedback) (json.RawMessage, error) {
			var s seed
			if err := json.Unmarshal(input, &s); err != nil {
				return nil, err
			}
			nums := make([]int, s.Count)
			for i := range nums {
				nums[i] = i + 1
			}
			return json.Marshal(nums)
		}),
		ordo.EvaluatorFunc(func(_ context.Context, goal string, output json.RawMessage) (ordo.Verdict, error) {
			if goal == "" {
				return ordo.Verdict{}, errors.New("missing stage goal")
			}
			var nums []int
			if err := json.Unmarshal(output, &nums); err != nil {
				return ordo.Verdict{}, err
			}
			if len(nums) != itemCount {
				return ordo.Verdict{Pass: false, Reason: "unexpected item count"}, nil
			}
			return ordo.Verdict{Pass: true, Reason: "expanded all items"}, nil
		}),
	))

	// Stage 2: JSON array auto-parallelized and auto-integrated in order.
	mustAdd(t, o.AddStage(
		"double",
		"all numbers are doubled",
		ordo.WorkerFunc(func(_ context.Context, input json.RawMessage, _ *ordo.Feedback) (json.RawMessage, error) {
			cur := inFlight.Add(1)
			for {
				prev := maxInFlight.Load()
				if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
					break
				}
			}
			time.Sleep(5 * time.Millisecond)
			inFlight.Add(-1)

			var n int
			if err := json.Unmarshal(input, &n); err != nil {
				return nil, err
			}
			return json.Marshal(n * 2)
		}),
		ordo.EvaluatorFunc(func(_ context.Context, _ string, output json.RawMessage) (ordo.Verdict, error) {
			var nums []int
			if err := json.Unmarshal(output, &nums); err != nil {
				return ordo.Verdict{}, err
			}
			if len(nums) != itemCount {
				return ordo.Verdict{Pass: false, Reason: "missing doubled items"}, nil
			}
			return ordo.Verdict{Pass: true, Reason: "all items doubled"}, nil
		}),
	))

	// Stage 3: mechanical persistence stage (no workflow-level evaluation registered).
	mustAdd(t, o.AddMechanicalStage(
		"save",
		ordo.WorkerFunc(func(_ context.Context, input json.RawMessage, _ *ordo.Feedback) (json.RawMessage, error) {
			var nums []int
			if err := json.Unmarshal(input, &nums); err != nil {
				return nil, err
			}
			return json.Marshal(persisted{Values: nums, Saved: true})
		}),
		ordo.WithSingle(),
	))

	outcome, err := o.Run(context.Background(), mustJSON(t, seed{Count: itemCount}))
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !outcome.Completed {
		t.Fatalf("expected Completed=true, got false (reason=%q)", outcome.Reason)
	}
	if peak := int(maxInFlight.Load()); peak > parallelism || peak < 2 {
		t.Fatalf("expected peak concurrency in [2, %d], got %d", parallelism, peak)
	}

	var got persisted
	if err := json.Unmarshal(outcome.Output, &got); err != nil {
		t.Fatalf("unmarshal output: %v", err)
	}
	if !got.Saved || len(got.Values) != itemCount {
		t.Fatalf("unexpected persisted output: %+v", got)
	}
	for i, v := range got.Values {
		want := (i + 1) * 2
		if v != want {
			t.Fatalf("index %d: got %d, want %d (order must be deterministic)", i, v, want)
		}
	}

	if len(outcome.History) != 3 {
		t.Fatalf("expected 3 stage executions, got %d", len(outcome.History))
	}
	if outcome.History[1].ParallelItems != itemCount {
		t.Fatalf("expected ParallelItems=%d, got %d", itemCount, outcome.History[1].ParallelItems)
	}
	if outcome.History[2].Evaluated || outcome.History[2].ParallelItems != 1 {
		t.Fatalf("unexpected mechanical stage execution: %+v", outcome.History[2])
	}
	if len(outcome.Failures) != 0 {
		t.Fatalf("expected no failures, got %+v", outcome.Failures)
	}
}

func TestDefaultParallelismAndEmptyArray(t *testing.T) {
	t.Run("default parallelism caps concurrency at 16", func(t *testing.T) {
		var (
			inFlight    atomic.Int32
			maxInFlight atomic.Int32
		)

		o, err := ordo.NewOrdo()
		if err != nil {
			t.Fatalf("NewOrdo: %v", err)
		}
		mustAdd(t, o.AddMechanicalStage(
			"fanout",
			ordo.WorkerFunc(func(_ context.Context, input json.RawMessage, _ *ordo.Feedback) (json.RawMessage, error) {
				cur := inFlight.Add(1)
				for {
					prev := maxInFlight.Load()
					if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
						break
					}
				}
				time.Sleep(10 * time.Millisecond)
				inFlight.Add(-1)
				return input, nil
			}),
		))

		items := make([]int, 40)
		for i := range items {
			items[i] = i
		}
		outcome, err := o.Run(context.Background(), mustJSON(t, items))
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		if !outcome.Completed {
			t.Fatalf("expected completed")
		}
		if peak := int(maxInFlight.Load()); peak > ordo.DefaultParallelism {
			t.Fatalf("peak concurrency %d exceeded DefaultParallelism %d", peak, ordo.DefaultParallelism)
		}
	})

	t.Run("empty JSON array skips worker calls and evaluates empty array", func(t *testing.T) {
		workerCalls := 0
		o, err := ordo.NewOrdo()
		if err != nil {
			t.Fatalf("NewOrdo: %v", err)
		}
		mustAdd(t, o.AddStage(
			"empty-safe",
			"handle empty list",
			ordo.WorkerFunc(func(_ context.Context, input json.RawMessage, _ *ordo.Feedback) (json.RawMessage, error) {
				workerCalls++
				return input, nil
			}),
			ordo.EvaluatorFunc(func(_ context.Context, _ string, output json.RawMessage) (ordo.Verdict, error) {
				if string(output) != "[]" {
					return ordo.Verdict{Pass: false, Reason: "expected empty array"}, nil
				}
				return ordo.Verdict{Pass: true, Reason: "empty array accepted"}, nil
			}),
		))

		outcome, err := o.Run(context.Background(), json.RawMessage(`[]`))
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		if !outcome.Completed || workerCalls != 0 || string(outcome.Output) != "[]" {
			t.Fatalf("unexpected outcome: completed=%v workerCalls=%d output=%s", outcome.Completed, workerCalls, outcome.Output)
		}
	})
}

func TestStageEvaluationLoop_FeedbackAndExhaustionPolicies(t *testing.T) {
	t.Run("array stage retries with per-element PreviousOutput and passes on round 2", func(t *testing.T) {
		o, err := ordo.NewOrdo()
		if err != nil {
			t.Fatalf("NewOrdo: %v", err)
		}
		mustAdd(t, o.AddStage(
			"boost",
			"every element is at least 10",
			ordo.WorkerFunc(func(_ context.Context, input json.RawMessage, fb *ordo.Feedback) (json.RawMessage, error) {
				var n int
				if err := json.Unmarshal(input, &n); err != nil {
					return nil, err
				}
				if fb == nil {
					return json.Marshal(n + 1)
				}
				if fb.FromLoopback || fb.Round != 2 || fb.Reason != "values still below 10" {
					return nil, fmt.Errorf("unexpected feedback: %+v", fb)
				}
				var prev int
				if err := json.Unmarshal(fb.PreviousOutput, &prev); err != nil {
					return nil, fmt.Errorf("unmarshal per-item previous output: %w", err)
				}
				return json.Marshal(prev + 10)
			}),
			ordo.EvaluatorFunc(func(_ context.Context, _ string, output json.RawMessage) (ordo.Verdict, error) {
				var nums []int
				if err := json.Unmarshal(output, &nums); err != nil {
					return ordo.Verdict{}, err
				}
				for _, n := range nums {
					if n < 10 {
						return ordo.Verdict{Pass: false, Reason: "values still below 10"}, nil
					}
				}
				return ordo.Verdict{Pass: true, Reason: "all values >= 10"}, nil
			}),
		))

		outcome, err := o.Run(context.Background(), json.RawMessage(`[1,2,3]`))
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		if !outcome.Completed {
			t.Fatalf("expected Completed=true")
		}
		if string(outcome.Output) != "[12,13,14]" {
			t.Fatalf("expected [12,13,14], got %s", outcome.Output)
		}
		if outcome.History[0].Rounds != 2 {
			t.Fatalf("expected 2 stage rounds, got %d", outcome.History[0].Rounds)
		}
		if len(outcome.Failures) != 1 || outcome.Failures[0].Scope != "stage" || outcome.Failures[0].Reason != "values still below 10" {
			t.Fatalf("expected round 1 failure preserved: %+v", outcome.Failures)
		}
	})

	t.Run("StopOnExhaustion stops workflow after max rounds and preserves all failure reasons", func(t *testing.T) {
		stage2Ran := false
		round := 0

		o, err := ordo.NewOrdo(ordo.WithMaxStageRounds(2))
		if err != nil {
			t.Fatalf("NewOrdo: %v", err)
		}
		mustAdd(t, o.AddStage(
			"strict",
			"must pass",
			ordo.WorkerFunc(func(_ context.Context, input json.RawMessage, _ *ordo.Feedback) (json.RawMessage, error) {
				return input, nil
			}),
			ordo.EvaluatorFunc(func(_ context.Context, _ string, _ json.RawMessage) (ordo.Verdict, error) {
				round++
				return ordo.Verdict{Pass: false, Reason: fmt.Sprintf("stage fail round %d", round)}, nil
			}),
			ordo.WithOnExhaustion(ordo.StopOnExhaustion),
		))
		mustAdd(t, o.AddMechanicalStage(
			"after",
			ordo.WorkerFunc(func(_ context.Context, input json.RawMessage, _ *ordo.Feedback) (json.RawMessage, error) {
				stage2Ran = true
				return input, nil
			}),
		))

		outcome, err := o.Run(context.Background(), json.RawMessage(`{"x":1}`))
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		if outcome.Completed {
			t.Fatalf("expected Completed=false")
		}
		if stage2Ran {
			t.Fatalf("stage 2 must not run on StopOnExhaustion")
		}
		if outcome.Reason != "stage fail round 2" {
			t.Fatalf("unexpected final reason: %q", outcome.Reason)
		}
		if len(outcome.Failures) != 2 || outcome.Failures[0].Reason != "stage fail round 1" || outcome.Failures[1].Reason != "stage fail round 2" {
			t.Fatalf("expected both round failures preserved, got %+v", outcome.Failures)
		}
	})

	t.Run("ContinueOnExhaustion proceeds to next stage and preserves failure reasons", func(t *testing.T) {
		stage2Ran := false

		o, err := ordo.NewOrdo(ordo.WithMaxStageRounds(2))
		if err != nil {
			t.Fatalf("NewOrdo: %v", err)
		}
		mustAdd(t, o.AddStage(
			"best-effort",
			"ideal quality",
			ordo.WorkerFunc(func(_ context.Context, input json.RawMessage, _ *ordo.Feedback) (json.RawMessage, error) {
				return input, nil
			}),
			ordo.EvaluatorFunc(func(_ context.Context, _ string, _ json.RawMessage) (ordo.Verdict, error) {
				return ordo.Verdict{Pass: false, Reason: "coverage still partial"}, nil
			}),
			ordo.WithOnExhaustion(ordo.ContinueOnExhaustion),
		))
		mustAdd(t, o.AddMechanicalStage(
			"finalize",
			ordo.WorkerFunc(func(_ context.Context, _ json.RawMessage, _ *ordo.Feedback) (json.RawMessage, error) {
				stage2Ran = true
				return json.RawMessage(`{"finalized":true}`), nil
			}),
		))

		outcome, err := o.Run(context.Background(), json.RawMessage(`{}`))
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		if !stage2Ran || !outcome.Completed {
			t.Fatalf("expected stage 2 to run and workflow complete: stage2Ran=%v completed=%v", stage2Ran, outcome.Completed)
		}
		if len(outcome.Failures) != 2 {
			t.Fatalf("expected 2 preserved stage failure records, got %+v", outcome.Failures)
		}
	})
}

func TestWorkflowEvalStage_WithLoopbackAndTrailingSave(t *testing.T) {
	t.Run("loopback stage with nil worker loops back to stage 1 then runs save on pass", func(t *testing.T) {
		var seenInput json.RawMessage
		var seenFB *ordo.Feedback
		saveCalls := 0

		o, err := ordo.NewOrdo()
		if err != nil {
			t.Fatalf("NewOrdo: %v", err)
		}

		// Stage 1
		mustAdd(t, o.AddStage(
			"draft",
			"produce draft",
			ordo.WorkerFunc(func(_ context.Context, input json.RawMessage, fb *ordo.Feedback) (json.RawMessage, error) {
				if fb != nil {
					seenInput = input
					cp := *fb
					seenFB = &cp
					return json.RawMessage(`{"quality":"high"}`), nil
				}
				return json.RawMessage(`{"quality":"low"}`), nil
			}),
			ordo.EvaluatorFunc(func(_ context.Context, _ string, _ json.RawMessage) (ordo.Verdict, error) {
				return ordo.Verdict{Pass: true, Reason: "draft created"}, nil
			}),
		))

		// Stage 2: workflow-level evaluation stage (nil worker evaluates stage 1 output directly)
		mustAdd(t, o.AddStage(
			"workflow-eval",
			"overall quality must be high",
			nil,
			ordo.EvaluatorFunc(func(_ context.Context, _ string, output json.RawMessage) (ordo.Verdict, error) {
				if strings.Contains(string(output), `"low"`) {
					return ordo.Verdict{Pass: false, Reason: "quality must be high"}, nil
				}
				return ordo.Verdict{Pass: true, Reason: "workflow quality satisfied"}, nil
			}),
			ordo.WithLoopback(""),
		))

		// Stage 3: state save runs only after workflow-eval passes
		mustAdd(t, o.AddMechanicalStage(
			"save",
			ordo.WorkerFunc(func(_ context.Context, input json.RawMessage, _ *ordo.Feedback) (json.RawMessage, error) {
				saveCalls++
				return json.RawMessage(fmt.Sprintf(`{"saved":%s}`, input)), nil
			}),
		))

		outcome, err := o.Run(context.Background(), json.RawMessage(`{"topic":"coffee"}`))
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		if !outcome.Completed {
			t.Fatalf("expected Completed=true")
		}
		if saveCalls != 1 {
			t.Fatalf("expected save to run once after workflow-eval passed, got %d", saveCalls)
		}
		if string(outcome.Output) != `{"saved":{"quality":"high"}}` {
			t.Fatalf("unexpected final output: %s", outcome.Output)
		}
		if string(seenInput) != `{"topic":"coffee"}` {
			t.Fatalf("expected stage 1 loopback to receive original input, got %s", seenInput)
		}
		if seenFB == nil || !seenFB.FromLoopback || seenFB.FromStage != "workflow-eval" || seenFB.Reason != "quality must be high" || string(seenFB.PreviousOutput) != `{"quality":"low"}` {
			t.Fatalf("unexpected loopback feedback: %+v", seenFB)
		}
		if len(outcome.Failures) != 1 || outcome.Failures[0].Scope != "loopback" || outcome.Failures[0].StageName != "workflow-eval" {
			t.Fatalf("expected loopback failure recorded: %+v", outcome.Failures)
		}
	})

	t.Run("loopback stage with worker and Verdict.NextStage routes to intermediate stage", func(t *testing.T) {
		var executed []string
		var refineLoopInput json.RawMessage

		o, err := ordo.NewOrdo()
		if err != nil {
			t.Fatalf("NewOrdo: %v", err)
		}

		mustAdd(t, o.AddMechanicalStage("extract", ordo.WorkerFunc(func(_ context.Context, _ json.RawMessage, _ *ordo.Feedback) (json.RawMessage, error) {
			executed = append(executed, "extract")
			return json.RawMessage(`{"extracted":true}`), nil
		})))
		mustAdd(t, o.AddMechanicalStage("refine", ordo.WorkerFunc(func(_ context.Context, input json.RawMessage, fb *ordo.Feedback) (json.RawMessage, error) {
			executed = append(executed, "refine")
			if fb != nil && fb.FromLoopback {
				refineLoopInput = input
				return json.RawMessage(`{"refined":2}`), nil
			}
			return json.RawMessage(`{"refined":1}`), nil
		})))
		mustAdd(t, o.AddStage(
			"workflow-eval",
			"verify refined output",
			ordo.WorkerFunc(func(_ context.Context, input json.RawMessage, _ *ordo.Feedback) (json.RawMessage, error) {
				executed = append(executed, "workflow-eval-worker")
				return input, nil
			}),
			ordo.EvaluatorFunc(func(_ context.Context, _ string, output json.RawMessage) (ordo.Verdict, error) {
				if strings.Contains(string(output), `:1`) {
					return ordo.Verdict{Pass: false, Reason: "needs refinement", NextStage: "refine"}, nil
				}
				return ordo.Verdict{Pass: true, Reason: "refined ok"}, nil
			}),
			ordo.WithLoopback("extract"),
		))
		mustAdd(t, o.AddMechanicalStage("save", ordo.WorkerFunc(func(_ context.Context, input json.RawMessage, _ *ordo.Feedback) (json.RawMessage, error) {
			executed = append(executed, "save")
			return input, nil
		})))

		outcome, err := o.Run(context.Background(), json.RawMessage(`{}`))
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		if !outcome.Completed {
			t.Fatalf("expected Completed=true")
		}
		want := "extract,refine,workflow-eval-worker,refine,workflow-eval-worker,save"
		if got := strings.Join(executed, ","); got != want {
			t.Fatalf("stage order: got %q, want %q", got, want)
		}
		if string(refineLoopInput) != `{"extracted":true}` {
			t.Fatalf("expected refine loopback input to match stage 2 input, got %s", refineLoopInput)
		}
	})

	t.Run("loopback exhaustion with StopOnExhaustion skips trailing save and preserves all failure reasons", func(t *testing.T) {
		round := 0
		saveRan := false

		o, err := ordo.NewOrdo(ordo.WithMaxLoopbackRounds(3))
		if err != nil {
			t.Fatalf("NewOrdo: %v", err)
		}
		mustAdd(t, o.AddMechanicalStage("work", ordo.WorkerFunc(func(_ context.Context, input json.RawMessage, _ *ordo.Feedback) (json.RawMessage, error) {
			return input, nil
		})))
		mustAdd(t, o.AddStage(
			"workflow-eval",
			"unreachable goal",
			nil,
			ordo.EvaluatorFunc(func(_ context.Context, _ string, _ json.RawMessage) (ordo.Verdict, error) {
				round++
				return ordo.Verdict{Pass: false, Reason: fmt.Sprintf("missing detail round %d", round)}, nil
			}),
			ordo.WithLoopback("work"),
		))
		mustAdd(t, o.AddMechanicalStage("save", ordo.WorkerFunc(func(_ context.Context, input json.RawMessage, _ *ordo.Feedback) (json.RawMessage, error) {
			saveRan = true
			return input, nil
		})))

		outcome, err := o.Run(context.Background(), json.RawMessage(`{}`))
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		if outcome.Completed {
			t.Fatalf("expected Completed=false")
		}
		if saveRan {
			t.Fatalf("save stage must not run when workflow-eval exhausts with StopOnExhaustion")
		}
		if outcome.Reason != "missing detail round 3" {
			t.Fatalf("unexpected final reason: %q", outcome.Reason)
		}
		if len(outcome.Failures) != 3 {
			t.Fatalf("expected 3 loopback failures preserved, got %+v", outcome.Failures)
		}
	})

	t.Run("loopback exhaustion with ContinueOnExhaustion proceeds to trailing stage", func(t *testing.T) {
		saveRan := false

		o, err := ordo.NewOrdo(ordo.WithMaxLoopbackRounds(2))
		if err != nil {
			t.Fatalf("NewOrdo: %v", err)
		}
		mustAdd(t, o.AddMechanicalStage("work", ordo.WorkerFunc(func(_ context.Context, input json.RawMessage, _ *ordo.Feedback) (json.RawMessage, error) {
			return input, nil
		})))
		mustAdd(t, o.AddStage(
			"workflow-eval",
			"ideal goal",
			nil,
			ordo.EvaluatorFunc(func(_ context.Context, _ string, _ json.RawMessage) (ordo.Verdict, error) {
				return ordo.Verdict{Pass: false, Reason: "still below ideal"}, nil
			}),
			ordo.WithLoopback("work"),
			ordo.WithOnExhaustion(ordo.ContinueOnExhaustion),
		))
		mustAdd(t, o.AddMechanicalStage("save", ordo.WorkerFunc(func(_ context.Context, input json.RawMessage, _ *ordo.Feedback) (json.RawMessage, error) {
			saveRan = true
			return input, nil
		})))

		outcome, err := o.Run(context.Background(), json.RawMessage(`{}`))
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		if !saveRan || !outcome.Completed {
			t.Fatalf("expected save to run and complete: saveRan=%v completed=%v", saveRan, outcome.Completed)
		}
		if len(outcome.Failures) != 2 {
			t.Fatalf("expected 2 loopback failures preserved, got %+v", outcome.Failures)
		}
	})
}

func TestSystemErrorsAndCancellation(t *testing.T) {
	okEval := ordo.EvaluatorFunc(func(_ context.Context, _ string, _ json.RawMessage) (ordo.Verdict, error) {
		return ordo.Verdict{Pass: true, Reason: "ok"}, nil
	})
	echoWorker := ordo.WorkerFunc(func(_ context.Context, input json.RawMessage, _ *ordo.Feedback) (json.RawMessage, error) {
		return input, nil
	})

	t.Run("Run with zero registered stages fails fast", func(t *testing.T) {
		o, err := ordo.NewOrdo()
		if err != nil {
			t.Fatalf("NewOrdo: %v", err)
		}
		_, err = o.Run(context.Background(), json.RawMessage(`{}`))
		if !errors.Is(err, ordo.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig, got %v", err)
		}
	})

	t.Run("invalid workflow input JSON fails fast", func(t *testing.T) {
		o, err := ordo.NewOrdo()
		if err != nil {
			t.Fatalf("NewOrdo: %v", err)
		}
		mustAdd(t, o.AddStage("s1", "goal", echoWorker, okEval))
		_, err = o.Run(context.Background(), json.RawMessage(`{invalid`))
		if !errors.Is(err, ordo.ErrInvalidJSON) {
			t.Fatalf("expected ErrInvalidJSON, got %v", err)
		}
	})

	t.Run("worker system error aborts immediately without retry", func(t *testing.T) {
		workerErr := errors.New("api unreachable")
		calls := 0
		o, err := ordo.NewOrdo()
		if err != nil {
			t.Fatalf("NewOrdo: %v", err)
		}
		mustAdd(t, o.AddStage("s1", "goal", ordo.WorkerFunc(func(_ context.Context, _ json.RawMessage, _ *ordo.Feedback) (json.RawMessage, error) {
			calls++
			return nil, workerErr
		}), okEval))
		_, err = o.Run(context.Background(), json.RawMessage(`{}`))
		if !errors.Is(err, workerErr) {
			t.Fatalf("expected worker error, got %v", err)
		}
		if calls != 1 {
			t.Fatalf("expected 1 call without retry, got %d", calls)
		}
	})

	t.Run("invalid worker JSON fails fast", func(t *testing.T) {
		o, err := ordo.NewOrdo()
		if err != nil {
			t.Fatalf("NewOrdo: %v", err)
		}
		mustAdd(t, o.AddStage("s1", "goal", ordo.WorkerFunc(func(_ context.Context, _ json.RawMessage, _ *ordo.Feedback) (json.RawMessage, error) {
			return json.RawMessage(`not-json`), nil
		}), okEval))
		_, err = o.Run(context.Background(), json.RawMessage(`{}`))
		if !errors.Is(err, ordo.ErrInvalidJSON) {
			t.Fatalf("expected ErrInvalidJSON, got %v", err)
		}
	})

	t.Run("empty verdict reason fails fast", func(t *testing.T) {
		o, err := ordo.NewOrdo()
		if err != nil {
			t.Fatalf("NewOrdo: %v", err)
		}
		mustAdd(t, o.AddStage("s1", "goal", echoWorker, ordo.EvaluatorFunc(func(_ context.Context, _ string, _ json.RawMessage) (ordo.Verdict, error) {
			return ordo.Verdict{Pass: true, Reason: "  "}, nil
		})))
		_, err = o.Run(context.Background(), json.RawMessage(`{}`))
		if !errors.Is(err, ordo.ErrEmptyReason) {
			t.Fatalf("expected ErrEmptyReason, got %v", err)
		}
	})

	t.Run("unknown Verdict.NextStage fails fast", func(t *testing.T) {
		o, err := ordo.NewOrdo()
		if err != nil {
			t.Fatalf("NewOrdo: %v", err)
		}
		mustAdd(t, o.AddMechanicalStage("s1", echoWorker))
		mustAdd(t, o.AddStage("eval", "wf", nil, ordo.EvaluatorFunc(func(_ context.Context, _ string, _ json.RawMessage) (ordo.Verdict, error) {
			return ordo.Verdict{Pass: false, Reason: "bad", NextStage: "missing"}, nil
		}), ordo.WithLoopback("s1")))
		_, err = o.Run(context.Background(), json.RawMessage(`{}`))
		if !errors.Is(err, ordo.ErrUnknownStage) {
			t.Fatalf("expected ErrUnknownStage, got %v", err)
		}
	})

	t.Run("Verdict.NextStage pointing to self or future stage fails fast", func(t *testing.T) {
		o, err := ordo.NewOrdo()
		if err != nil {
			t.Fatalf("NewOrdo: %v", err)
		}
		mustAdd(t, o.AddMechanicalStage("s1", echoWorker))
		mustAdd(t, o.AddStage("eval", "wf", nil, ordo.EvaluatorFunc(func(_ context.Context, _ string, _ json.RawMessage) (ordo.Verdict, error) {
			return ordo.Verdict{Pass: false, Reason: "bad", NextStage: "save"}, nil
		}), ordo.WithLoopback("s1")))
		mustAdd(t, o.AddMechanicalStage("save", echoWorker))
		_, err = o.Run(context.Background(), json.RawMessage(`{}`))
		if !errors.Is(err, ordo.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig, got %v", err)
		}
	})

	t.Run("context cancellation aborts parallel worker pool", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		o, err := ordo.NewOrdo()
		if err != nil {
			t.Fatalf("NewOrdo: %v", err)
		}
		mustAdd(t, o.AddStage("s1", "goal", ordo.WorkerFunc(func(wctx context.Context, input json.RawMessage, _ *ordo.Feedback) (json.RawMessage, error) {
			if string(input) == "1" {
				cancel()
			}
			<-wctx.Done()
			return nil, wctx.Err()
		}), okEval))
		_, err = o.Run(ctx, json.RawMessage(`[1,2]`))
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	})
}

func TestBoundaryValidation_NewOrdoAndAddStage(t *testing.T) {
	okEval := ordo.EvaluatorFunc(func(_ context.Context, _ string, _ json.RawMessage) (ordo.Verdict, error) {
		return ordo.Verdict{Pass: true, Reason: "ok"}, nil
	})
	okWorker := ordo.WorkerFunc(func(_ context.Context, input json.RawMessage, _ *ordo.Feedback) (json.RawMessage, error) {
		return input, nil
	})

	cases := []struct {
		name    string
		wantErr error
		run     func() error
	}{
		{
			name:    "negative parallelism",
			wantErr: ordo.ErrInvalidConfig,
			run: func() error {
				_, err := ordo.NewOrdo(ordo.WithParallelism(-1))
				return err
			},
		},
		{
			name:    "negative maxStageRounds",
			wantErr: ordo.ErrInvalidConfig,
			run: func() error {
				_, err := ordo.NewOrdo(ordo.WithMaxStageRounds(-1))
				return err
			},
		},
		{
			name:    "negative maxLoopbackRounds",
			wantErr: ordo.ErrInvalidConfig,
			run: func() error {
				_, err := ordo.NewOrdo(ordo.WithMaxLoopbackRounds(-1))
				return err
			},
		},
		{
			name:    "AddStage empty name",
			wantErr: ordo.ErrInvalidConfig,
			run: func() error {
				o, _ := ordo.NewOrdo()
				return o.AddStage("", "goal", okWorker, okEval)
			},
		},
		{
			name:    "AddStage duplicate name",
			wantErr: ordo.ErrInvalidConfig,
			run: func() error {
				o, _ := ordo.NewOrdo()
				_ = o.AddStage("dup", "goal", okWorker, okEval)
				return o.AddStage("dup", "goal", okWorker, okEval)
			},
		},
		{
			name:    "AddStage empty goal",
			wantErr: ordo.ErrInvalidConfig,
			run: func() error {
				o, _ := ordo.NewOrdo()
				return o.AddStage("s1", "  ", okWorker, okEval)
			},
		},
		{
			name:    "AddStage nil worker without WithLoopback",
			wantErr: ordo.ErrInvalidConfig,
			run: func() error {
				o, _ := ordo.NewOrdo()
				return o.AddStage("s1", "goal", nil, okEval)
			},
		},
		{
			name:    "AddStage nil evaluator",
			wantErr: ordo.ErrInvalidConfig,
			run: func() error {
				o, _ := ordo.NewOrdo()
				return o.AddStage("s1", "goal", okWorker, nil)
			},
		},
		{
			name:    "AddStage invalid OnExhaustion",
			wantErr: ordo.ErrInvalidConfig,
			run: func() error {
				o, _ := ordo.NewOrdo()
				return o.AddStage("s1", "goal", okWorker, okEval, ordo.WithOnExhaustion(ordo.ExhaustionPolicy(99)))
			},
		},
		{
			name:    "AddStage WithLoopback as first stage",
			wantErr: ordo.ErrInvalidConfig,
			run: func() error {
				o, _ := ordo.NewOrdo()
				return o.AddStage("eval", "goal", nil, okEval, ordo.WithLoopback(""))
			},
		},
		{
			name:    "AddStage WithLoopback unknown target",
			wantErr: ordo.ErrUnknownStage,
			run: func() error {
				o, _ := ordo.NewOrdo()
				_ = o.AddMechanicalStage("s1", okWorker)
				return o.AddStage("eval", "goal", nil, okEval, ordo.WithLoopback("missing"))
			},
		},
		{
			name:    "AddMechanicalStage empty name",
			wantErr: ordo.ErrInvalidConfig,
			run: func() error {
				o, _ := ordo.NewOrdo()
				return o.AddMechanicalStage("", okWorker)
			},
		},
		{
			name:    "AddMechanicalStage duplicate name",
			wantErr: ordo.ErrInvalidConfig,
			run: func() error {
				o, _ := ordo.NewOrdo()
				_ = o.AddStage("dup", "goal", okWorker, okEval)
				return o.AddMechanicalStage("dup", okWorker)
			},
		},
		{
			name:    "AddMechanicalStage nil worker",
			wantErr: ordo.ErrInvalidConfig,
			run: func() error {
				o, _ := ordo.NewOrdo()
				return o.AddMechanicalStage("s1", nil)
			},
		},
		{
			name:    "AddMechanicalStage with WithLoopback rejected",
			wantErr: ordo.ErrInvalidConfig,
			run: func() error {
				o, _ := ordo.NewOrdo()
				_ = o.AddMechanicalStage("s1", okWorker)
				return o.AddMechanicalStage("s2", okWorker, ordo.WithLoopback("s1"))
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.run(); !errors.Is(err, tc.wantErr) {
				t.Fatalf("expected %v, got %v", tc.wantErr, err)
			}
		})
	}
}
