package ordo

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
)

// StageOption configures optional behavior when registering a stage.
type StageOption func(*stage)

// WithSingle disables automatic JSON array fan-out for the stage and passes the entire input JSON to Worker once.
func WithSingle() StageOption {
	return func(s *stage) {
		s.single = true
	}
}

// WithOnExhaustion sets the behavior when evaluation exhausts its retry rounds.
func WithOnExhaustion(policy ExhaustionPolicy) StageOption {
	return func(s *stage) {
		s.onExhaustion = policy
	}
}

// WithLoopback configures an AddStage stage as a workflow-level evaluation point:
// on evaluation failure, execution loops back to targetStage (or the first registered stage when empty)
// instead of retrying only this stage. On pass, execution proceeds to the next registered stage.
// When Worker is nil on a loopback stage, the previous stage output is evaluated directly.
func WithLoopback(targetStage string) StageOption {
	return func(s *stage) {
		s.loopback = true
		s.loopbackTarget = targetStage
	}
}

type stage struct {
	name           string
	goal           string
	skipGoal       bool
	single         bool
	loopback       bool
	loopbackTarget string
	worker         Worker
	evaluator      Evaluator
	onExhaustion   ExhaustionPolicy
}

func (s stage) evaluate(ctx context.Context, output json.RawMessage) (Verdict, error) {
	return s.evaluator.Evaluate(ctx, s.goal, output)
}

func validateStage(s stage) error {
	if strings.TrimSpace(s.name) == "" {
		return fmt.Errorf("%w: stage name is required", ErrInvalidConfig)
	}
	if !s.onExhaustion.isValid() {
		return fmt.Errorf("%w: stage %q has invalid OnExhaustion %d", ErrInvalidConfig, s.name, s.onExhaustion)
	}
	if s.skipGoal {
		if s.worker == nil {
			return fmt.Errorf("%w: stage %q requires Worker", ErrInvalidConfig, s.name)
		}
		if s.loopback {
			return fmt.Errorf("%w: mechanical stage %q cannot use WithLoopback", ErrInvalidConfig, s.name)
		}
		return nil
	}
	if !s.loopback && s.worker == nil {
		return fmt.Errorf("%w: stage %q requires Worker", ErrInvalidConfig, s.name)
	}
	if strings.TrimSpace(s.goal) == "" {
		return fmt.Errorf("%w: stage %q requires Goal", ErrInvalidConfig, s.name)
	}
	if s.evaluator == nil {
		return fmt.Errorf("%w: stage %q requires Evaluator", ErrInvalidConfig, s.name)
	}
	return nil
}

func splitJSONArray(raw json.RawMessage) ([]json.RawMessage, bool, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '[' {
		return nil, false, nil
	}
	var items []json.RawMessage
	if err := json.Unmarshal(trimmed, &items); err != nil {
		return nil, false, fmt.Errorf("%w: decode json array: %v", ErrInvalidJSON, err)
	}
	return items, true, nil
}

func cloneFeedback(fb *Feedback, prevOutput json.RawMessage) *Feedback {
	if fb == nil {
		return nil
	}
	cp := *fb
	if prevOutput != nil {
		cp.PreviousOutput = bytes.Clone(prevOutput)
	} else {
		cp.PreviousOutput = bytes.Clone(fb.PreviousOutput)
	}
	return &cp
}

func executeStageWorkers(
	ctx context.Context,
	parallelism int,
	s stage,
	input json.RawMessage,
	feedback *Feedback,
	prevItems []json.RawMessage,
) (json.RawMessage, []json.RawMessage, int, error) {
	if s.worker == nil {
		return bytes.Clone(input), nil, 0, nil
	}
	if !s.single {
		items, isArray, err := splitJSONArray(input)
		if err != nil {
			return nil, nil, 0, err
		}
		if isArray {
			if len(items) == 0 {
				return json.RawMessage("[]"), nil, 0, nil
			}
			outputs, err := runParallel(ctx, parallelism, len(items), func(runCtx context.Context, idx int) (json.RawMessage, error) {
				var prev json.RawMessage
				if len(prevItems) == len(items) {
					prev = prevItems[idx]
				}
				out, err := s.worker.Work(runCtx, bytes.Clone(items[idx]), cloneFeedback(feedback, prev))
				if err != nil {
					return nil, fmt.Errorf("stage %q worker[%d]: %w", s.name, idx, err)
				}
				if err := validateJSON(fmt.Sprintf("stage %q worker[%d] output", s.name, idx), out); err != nil {
					return nil, err
				}
				return out, nil
			})
			if err != nil {
				return nil, nil, 0, err
			}
			integrated, err := json.Marshal(outputs)
			if err != nil {
				return nil, nil, 0, fmt.Errorf("stage %q integrate outputs: %w", s.name, err)
			}
			return integrated, outputs, len(items), nil
		}
	}

	out, err := s.worker.Work(ctx, bytes.Clone(input), cloneFeedback(feedback, nil))
	if err != nil {
		return nil, nil, 0, fmt.Errorf("stage %q worker: %w", s.name, err)
	}
	if err := validateJSON(fmt.Sprintf("stage %q worker output", s.name), out); err != nil {
		return nil, nil, 0, err
	}
	return out, nil, 1, nil
}

func runStage(
	ctx context.Context,
	parallelism int,
	maxStageRounds int,
	s stage,
	input json.RawMessage,
	initialFeedback *Feedback,
) (json.RawMessage, StageExecution, []FailureRecord, error) {
	if s.skipGoal {
		out, _, parallelItems, err := executeStageWorkers(ctx, parallelism, s, input, initialFeedback, nil)
		if err != nil {
			return nil, StageExecution{}, nil, err
		}
		exec := StageExecution{
			StageName:     s.name,
			Evaluated:     false,
			ParallelItems: parallelItems,
			Rounds:        1,
			Verdict:       Verdict{Pass: true, Reason: "skipped: mechanical stage"},
			OnExhaustion:  s.onExhaustion,
		}
		return out, exec, nil, nil
	}

	feedback := initialFeedback
	var (
		prevItems         []json.RawMessage
		lastOutput        json.RawMessage
		lastVerdict       Verdict
		lastParallelItems int
		roundHistory      []StageRound
		failures          []FailureRecord
	)

	for round := 1; round <= maxStageRounds; round++ {
		if err := ctx.Err(); err != nil {
			return nil, StageExecution{}, nil, err
		}
		out, itemOutputs, parallelItems, err := executeStageWorkers(ctx, parallelism, s, input, feedback, prevItems)
		if err != nil {
			return nil, StageExecution{}, nil, err
		}

		verdict, err := s.evaluate(ctx, out)
		if err != nil {
			return nil, StageExecution{}, nil, fmt.Errorf("stage %q evaluator round %d: %w", s.name, round, err)
		}
		if err := validateVerdict(fmt.Sprintf("stage %q round %d", s.name, round), verdict); err != nil {
			return nil, StageExecution{}, nil, err
		}

		roundHistory = append(roundHistory, StageRound{
			Round:   round,
			Verdict: verdict,
		})
		lastOutput = out
		lastVerdict = verdict
		lastParallelItems = parallelItems

		if verdict.Pass {
			exec := StageExecution{
				StageName:     s.name,
				Evaluated:     true,
				ParallelItems: parallelItems,
				Rounds:        round,
				Verdict:       verdict,
				OnExhaustion:  s.onExhaustion,
				RoundHistory:  roundHistory,
			}
			return out, exec, failures, nil
		}

		failures = append(failures, FailureRecord{
			Scope:     "stage",
			StageName: s.name,
			Round:     round,
			Reason:    verdict.Reason,
		})
		prevItems = itemOutputs
		feedback = &Feedback{
			Round:          round + 1,
			Reason:         verdict.Reason,
			PreviousOutput: bytes.Clone(out),
			FromLoopback:   false,
		}
	}

	exec := StageExecution{
		StageName:     s.name,
		Evaluated:     true,
		ParallelItems: lastParallelItems,
		Rounds:        maxStageRounds,
		Verdict:       lastVerdict,
		OnExhaustion:  s.onExhaustion,
		RoundHistory:  roundHistory,
	}
	return lastOutput, exec, failures, nil
}
