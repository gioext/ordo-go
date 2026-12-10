package ordo_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/gioext/ordo-go"
)

func ExampleNew() {
	// Mock connector (in production, use cloudflare.New(...).Model("openai/gpt-6-luna"), etc.)
	worker := ordo.ConnectorFunc(func(_ context.Context, req ordo.ModelRequest) (ordo.ModelResponse, error) {
		var env struct {
			Payload struct {
				Word string `json:"word"`
			} `json:"payload"`
		}
		if err := json.Unmarshal(req.Input, &env); err != nil {
			return ordo.ModelResponse{}, err
		}
		out, _ := json.Marshal(map[string]string{"word": strings.ToUpper(env.Payload.Word)})
		return ordo.ModelResponse{Output: out}, nil
	})

	polisher := ordo.ConnectorFunc(func(_ context.Context, req ordo.ModelRequest) (ordo.ModelResponse, error) {
		var env struct {
			Payload []ordo.Item `json:"payload"`
		}
		_ = json.Unmarshal(req.Input, &env)
		words := make([]string, 0, len(env.Payload))
		for _, it := range env.Payload {
			var v struct{ Word string }
			_ = json.Unmarshal(it.Payload, &v)
			words = append(words, v.Word)
		}
		out, _ := json.Marshal(map[string]any{"words": words})
		return ordo.ModelResponse{Output: out}, nil
	})

	wf, err := ordo.New(ordo.WithParallelism(16))
	if err != nil {
		panic(err)
	}

	// Stage 1: Parallel per-item execution with mechanical validation.
	_ = wf.AddStep(ordo.Step{
		Name:        "uppercase",
		Goal:        "convert each word to uppercase",
		Connector:   worker,
		Instruction: "Convert word to uppercase.",
		Validate: func(_ context.Context, _, out json.RawMessage, _ []ordo.Image) (*ordo.Violation, error) {
			var v struct{ Word string }
			if err := json.Unmarshal(out, &v); err != nil || v.Word != strings.ToUpper(v.Word) {
				return &ordo.Violation{
					Kind:                ordo.ViolationMechanical,
					Location:            "word",
					ImpactOrRequirement: "word must be uppercase",
				}, nil
			}
			return nil, nil
		},
	})

	// Stage 2: Single-pass final polish + mechanical check (no retry, no LLM re-evaluation).
	_ = wf.AddFinalize(ordo.Finalize{
		Name:        "finalize",
		Goal:        "assemble final word list",
		Connector:   polisher,
		Instruction: "Assemble accepted words.",
		Validate: func(_ context.Context, _, out json.RawMessage, _ []ordo.Image) (*ordo.Violation, error) {
			var v struct{ Words []string }
			if err := json.Unmarshal(out, &v); err != nil || len(v.Words) == 0 {
				return &ordo.Violation{
					Kind:                ordo.ViolationMechanical,
					Location:            "words",
					ImpactOrRequirement: "at least one word is required",
				}, nil
			}
			return nil, nil
		},
	})

	// Stage 3: Deterministic persistence runs only if all upstream stages succeeded.
	_ = wf.AddAction("persist", func(_ context.Context, input json.RawMessage) (ordo.ActionResult, error) {
		return ordo.ActionResult{Output: input, Reason: "saved"}, nil
	})

	run, err := wf.Run(context.Background(), json.RawMessage(`[{"key":"w1","payload":{"word":"alpha"}},{"key":"w2","payload":{"word":"beta"}}]`))
	if err != nil {
		panic(err)
	}
	fmt.Printf("status=%s output=%s\n", run.Status, run.Output)
	// Output:
	// status=completed output={"words":["ALPHA","BETA"]}
}
