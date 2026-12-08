package ordo

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
)

// planner is internal to Ordo and encapsulates stage progression, worker dispatch,
// and loopback routing.
type planner struct {
	stages            []stage
	stageIndex        map[string]int
	parallelism       int
	maxStageRounds    int
	maxLoopbackRounds int
}

func (p *planner) run(ctx context.Context, input json.RawMessage) (Outcome, error) {
	stageInputs := make([]json.RawMessage, len(p.stages))
	loopbackCounts := make([]int, len(p.stages))
	current := bytes.Clone(input)

	var (
		pendingFeedback *Feedback
		history         []StageExecution
		failures        []FailureRecord
	)

	for idx := 0; idx < len(p.stages); {
		if err := ctx.Err(); err != nil {
			return Outcome{}, err
		}

		s := p.stages[idx]
		stageInputs[idx] = bytes.Clone(current)

		initialFB := pendingFeedback
		pendingFeedback = nil

		if !s.loopback {
			out, exec, stageFailures, err := runStage(ctx, p.parallelism, p.maxStageRounds, s, current, initialFB)
			if err != nil {
				return Outcome{}, err
			}

			current = out
			history = append(history, exec)
			failures = append(failures, stageFailures...)

			if !exec.Verdict.Pass && s.onExhaustion == StopOnExhaustion {
				return Outcome{
					Completed: false,
					Output:    current,
					Reason:    exec.Verdict.Reason,
					History:   history,
					Failures:  failures,
				}, nil
			}
			idx++
			continue
		}

		loopbackCounts[idx]++
		round := loopbackCounts[idx]

		out, _, parallelItems, err := executeStageWorkers(ctx, p.parallelism, s, current, initialFB, nil)
		if err != nil {
			return Outcome{}, err
		}

		verdict, err := s.evaluate(ctx, out)
		if err != nil {
			return Outcome{}, fmt.Errorf("stage %q evaluator round %d: %w", s.name, round, err)
		}
		if err := validateVerdict(fmt.Sprintf("stage %q round %d", s.name, round), verdict); err != nil {
			return Outcome{}, err
		}

		exec := StageExecution{
			StageName:     s.name,
			Evaluated:     true,
			Loopback:      true,
			ParallelItems: parallelItems,
			Rounds:        round,
			Verdict:       verdict,
			OnExhaustion:  s.onExhaustion,
			RoundHistory: []StageRound{
				{Round: round, Verdict: verdict},
			},
		}
		current = out
		history = append(history, exec)

		if verdict.Pass {
			idx++
			continue
		}

		failures = append(failures, FailureRecord{
			Scope:     "loopback",
			StageName: s.name,
			Round:     round,
			Reason:    verdict.Reason,
		})

		if round >= p.maxLoopbackRounds {
			if s.onExhaustion == StopOnExhaustion {
				return Outcome{
					Completed: false,
					Output:    current,
					Reason:    verdict.Reason,
					History:   history,
					Failures:  failures,
				}, nil
			}
			idx++
			continue
		}

		targetName := strings.TrimSpace(s.loopbackTarget)
		if override := strings.TrimSpace(verdict.NextStage); override != "" {
			targetName = override
		}

		targetIdx := 0
		if targetName != "" {
			ti, ok := p.stageIndex[targetName]
			if !ok {
				return Outcome{}, fmt.Errorf("%w: %q", ErrUnknownStage, targetName)
			}
			if ti >= idx {
				return Outcome{}, fmt.Errorf("%w: loopback target %q must precede stage %q", ErrInvalidConfig, targetName, s.name)
			}
			targetIdx = ti
		}

		pendingFeedback = &Feedback{
			Round:          round,
			Reason:         verdict.Reason,
			PreviousOutput: bytes.Clone(out),
			FromLoopback:   true,
			FromStage:      s.name,
		}
		current = bytes.Clone(stageInputs[targetIdx])
		idx = targetIdx
	}

	reason := ""
	if len(history) > 0 {
		reason = history[len(history)-1].Verdict.Reason
	}
	return Outcome{
		Completed: true,
		Output:    current,
		Reason:    reason,
		History:   history,
		Failures:  failures,
	}, nil
}
