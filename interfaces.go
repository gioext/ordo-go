package ordo

import (
	"context"
	"encoding/json"
)

// Worker processes a single JSON input unit and returns a JSON output.
// When stage input is a JSON array and Stage.Single is false, Ordo runs Worker concurrently across elements.
type Worker interface {
	Work(ctx context.Context, input json.RawMessage, feedback *Feedback) (json.RawMessage, error)
}

// WorkerFunc is a function adapter implementing Worker.
type WorkerFunc func(ctx context.Context, input json.RawMessage, feedback *Feedback) (json.RawMessage, error)

// Work calls f(ctx, input, feedback).
func (f WorkerFunc) Work(ctx context.Context, input json.RawMessage, feedback *Feedback) (json.RawMessage, error) {
	return f(ctx, input, feedback)
}

// Evaluator evaluates an output JSON payload against a goal description.
// It is used for both stage-level evaluation (via Stage.Evaluate) and workflow-level evaluation.
type Evaluator interface {
	Evaluate(ctx context.Context, goal string, output json.RawMessage) (Verdict, error)
}

// EvaluatorFunc is a function adapter implementing Evaluator.
type EvaluatorFunc func(ctx context.Context, goal string, output json.RawMessage) (Verdict, error)

// Evaluate calls f(ctx, goal, output).
func (f EvaluatorFunc) Evaluate(ctx context.Context, goal string, output json.RawMessage) (Verdict, error) {
	return f(ctx, goal, output)
}
