package ordo

import "encoding/json"

// ExhaustionPolicy specifies how execution proceeds when evaluation retries are exhausted.
type ExhaustionPolicy int

const (
	// StopOnExhaustion stops the workflow as incomplete when retries are exhausted (default).
	StopOnExhaustion ExhaustionPolicy = iota
	// ContinueOnExhaustion records failure reasons and proceeds to the next stage.
	ContinueOnExhaustion
)

func (p ExhaustionPolicy) isValid() bool {
	return p == StopOnExhaustion || p == ContinueOnExhaustion
}

// Verdict represents an evaluation outcome for a stage.
// NextStage optionally overrides the loopback target stage name when Pass is false on a loopback stage.
type Verdict struct {
	Pass      bool   `json:"pass"`
	Reason    string `json:"reason"`
	NextStage string `json:"next_stage,omitempty"`
}

// Feedback carries prior output and evaluation failure reasons when retrying a stage
// or re-entering an earlier stage from a loopback evaluation stage.
// It is nil on the first execution of a stage.
type Feedback struct {
	Round          int             `json:"round"`
	Reason         string          `json:"reason"`
	PreviousOutput json.RawMessage `json:"previous_output,omitempty"`
	FromLoopback   bool            `json:"from_loopback"`
	FromStage      string          `json:"from_stage,omitempty"`
}

// StageRound records one evaluation round within a stage.
type StageRound struct {
	Round   int     `json:"round"`
	Verdict Verdict `json:"verdict"`
}

// StageExecution summarizes one execution of a stage and its evaluation rounds.
type StageExecution struct {
	StageName     string           `json:"stage_name"`
	Evaluated     bool             `json:"evaluated"`
	Loopback      bool             `json:"loopback,omitempty"`
	ParallelItems int              `json:"parallel_items"`
	Rounds        int              `json:"rounds"`
	Verdict       Verdict          `json:"verdict"`
	OnExhaustion  ExhaustionPolicy `json:"on_exhaustion"`
	RoundHistory  []StageRound     `json:"round_history,omitempty"`
}

// FailureRecord captures a failed evaluation at stage or loopback scope.
type FailureRecord struct {
	Scope     string `json:"scope"`
	StageName string `json:"stage_name"`
	Round     int    `json:"round"`
	Reason    string `json:"reason"`
}

// Outcome is the final result of Ordo.Run.
// Quality incompleteness returns Completed == false and nil error while preserving all failure reasons.
type Outcome struct {
	Completed bool             `json:"completed"`
	Output    json.RawMessage  `json:"output"`
	Reason    string           `json:"reason"`
	History   []StageExecution `json:"history"`
	Failures  []FailureRecord  `json:"failures,omitempty"`
}
