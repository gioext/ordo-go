package ordo_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/gioext/ordo-go"
)

func ExampleNewOrdo() {
	type savedResult struct {
		Words  []string `json:"words"`
		Stored bool     `json:"stored"`
	}

	o, err := ordo.NewOrdo(ordo.WithParallelism(16))
	if err != nil {
		panic(err)
	}

	// Stage 1: JSON array input is automatically processed in parallel per element and integrated back into a JSON array.
	if err := o.AddStage(
		"uppercase",
		"all words are converted to uppercase",
		ordo.WorkerFunc(func(_ context.Context, input json.RawMessage, _ *ordo.Feedback) (json.RawMessage, error) {
			var word string
			if err := json.Unmarshal(input, &word); err != nil {
				return nil, err
			}
			return json.Marshal(strings.ToUpper(word))
		}),
		ordo.EvaluatorFunc(func(_ context.Context, _ string, output json.RawMessage) (ordo.Verdict, error) {
			var words []string
			if err := json.Unmarshal(output, &words); err != nil {
				return ordo.Verdict{}, err
			}
			for _, w := range words {
				if w != strings.ToUpper(w) {
					return ordo.Verdict{Pass: false, Reason: "word not uppercased"}, nil
				}
			}
			return ordo.Verdict{Pass: true, Reason: "all words uppercased"}, nil
		}),
	); err != nil {
		panic(err)
	}

	// Stage 2 (optional): workflow-level evaluation stage that loops back to "uppercase" on failure.
	if err := o.AddStage(
		"workflow-eval",
		"converted words are ready to persist",
		nil,
		ordo.EvaluatorFunc(func(_ context.Context, _ string, output json.RawMessage) (ordo.Verdict, error) {
			var words []string
			if err := json.Unmarshal(output, &words); err != nil {
				return ordo.Verdict{}, err
			}
			if len(words) == 0 {
				return ordo.Verdict{Pass: false, Reason: "no words to store"}, nil
			}
			return ordo.Verdict{Pass: true, Reason: "ready to persist"}, nil
		}),
		ordo.WithLoopback("uppercase"),
	); err != nil {
		panic(err)
	}

	// Stage 3: Mechanical persistence stage runs only after workflow-eval passes.
	if err := o.AddMechanicalStage(
		"persist",
		ordo.WorkerFunc(func(_ context.Context, input json.RawMessage, _ *ordo.Feedback) (json.RawMessage, error) {
			var words []string
			if err := json.Unmarshal(input, &words); err != nil {
				return nil, err
			}
			return json.Marshal(savedResult{Words: words, Stored: true})
		}),
		ordo.WithSingle(),
	); err != nil {
		panic(err)
	}

	outcome, err := o.Run(context.Background(), json.RawMessage(`["alpha","beta"]`))
	if err != nil {
		panic(err)
	}
	fmt.Printf("completed=%v output=%s\n", outcome.Completed, outcome.Output)
	// Output:
	// completed=true output={"words":["ALPHA","BETA"],"stored":true}
}
