package ordo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

var (
	// ErrInvalidConfig indicates an invalid Ordo, Stage, or Connector configuration.
	ErrInvalidConfig = errors.New("ordo: invalid configuration")
	// ErrInvalidJSON indicates a payload is not valid JSON.
	ErrInvalidJSON = errors.New("ordo: invalid json")
	// ErrInvalidItem indicates an invalid Item envelope (missing/duplicate key or invalid payload JSON).
	ErrInvalidItem = errors.New("ordo: invalid item envelope")
	// ErrInvalidVerdict indicates a review verdict violated the fatal-violation contract.
	ErrInvalidVerdict = errors.New("ordo: invalid verdict")
)

type fatalError struct {
	err error
}

func (e *fatalError) Error() string { return e.err.Error() }
func (e *fatalError) Unwrap() error { return e.err }

// Fatal marks an error as an infrastructure or configuration failure (such as auth failure,
// invalid model/schema, or total API/DB outage) that must immediately abort the entire workflow.
// Ordinary non-fatal errors for individual items are retried within the item budget and
// excluded on exhaustion without stopping the rest of the stage.
func Fatal(err error) error {
	if err == nil {
		return nil
	}
	var fe *fatalError
	if errors.As(err, &fe) {
		return err
	}
	return &fatalError{err: err}
}

// IsFatal reports whether err (or any wrapped error in its chain) is marked as a fatal error.
func IsFatal(err error) bool {
	if err == nil {
		return false
	}
	var fe *fatalError
	return errors.As(err, &fe)
}

func validateJSON(label string, raw json.RawMessage) error {
	if len(raw) == 0 || !json.Valid(raw) {
		return fmt.Errorf("%w: %s", ErrInvalidJSON, label)
	}
	return nil
}

func validateItems(items []Item) ([]Item, error) {
	if len(items) == 0 {
		return []Item{}, nil
	}
	normalized := make([]Item, len(items))
	seen := make(map[string]struct{}, len(items))
	for i, it := range items {
		key := strings.TrimSpace(it.Key)
		if key == "" {
			return nil, fmt.Errorf("%w: item[%d]: key is required", ErrInvalidItem, i)
		}
		if err := validateJSON(fmt.Sprintf("item[%d] payload", i), it.Payload); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidItem, err)
		}
		if _, dup := seen[key]; dup {
			return nil, fmt.Errorf("%w: duplicate item key %q", ErrInvalidItem, key)
		}
		seen[key] = struct{}{}
		normalized[i] = Item{
			Key:          key,
			Payload:      it.Payload,
			OutputSchema: it.OutputSchema,
		}
	}
	return normalized, nil
}

// OutcomeStatus classifies the business outcome of a workflow or stage execution.
// Infrastructure or configuration failures return a non-nil error alongside StatusError.
type OutcomeStatus string

const (
	StatusRunning    OutcomeStatus = "running"
	StatusCompleted  OutcomeStatus = "completed"
	StatusEmpty      OutcomeStatus = "empty"
	StatusIncomplete OutcomeStatus = "incomplete"
	StatusError      OutcomeStatus = "error"
)

// StageKind identifies the category of a registered stage.
type StageKind string

const (
	StageFunc  StageKind = "func"
	StageModel StageKind = "model"
)

// Item is one task unit queued for parallel execution in a ModelStep.
// OutputSchema may optionally override ModelStep.OutputSchema for per-task dynamic schemas.
type Item struct {
	Key          string          `json:"key"`
	Payload      json.RawMessage `json:"payload"`
	OutputSchema json.RawMessage `json:"-"`
}

// ViolationKind enumerates the three fatal-violation criteria plus mechanical checks.
type ViolationKind string

const (
	ViolationMisleadsReader      ViolationKind = "misleads_reader"
	ViolationUnusableDownstream  ViolationKind = "unusable_downstream"
	ViolationExplicitRequirement ViolationKind = "explicit_requirement"
	ViolationMechanical          ViolationKind = "mechanical"
)

func (k ViolationKind) isValid() bool {
	switch k {
	case ViolationMisleadsReader,
		ViolationUnusableDownstream,
		ViolationExplicitRequirement,
		ViolationMechanical:
		return true
	default:
		return false
	}
}

// Violation pinpoints a concrete fatal issue that requires revision.
type Violation struct {
	Kind                ViolationKind `json:"kind"`
	Location            string        `json:"location"`
	ImpactOrRequirement string        `json:"impact_or_requirement"`
}

func validateViolation(v *Violation, allowMechanical bool) error {
	if v == nil {
		return fmt.Errorf("%w: violation is required", ErrInvalidVerdict)
	}
	if !v.Kind.isValid() {
		return fmt.Errorf("%w: invalid violation kind %q", ErrInvalidVerdict, v.Kind)
	}
	if !allowMechanical && v.Kind == ViolationMechanical {
		return fmt.Errorf("%w: review violation kind cannot be mechanical", ErrInvalidVerdict)
	}
	if strings.TrimSpace(v.Location) == "" {
		return fmt.Errorf("%w: violation location is required", ErrInvalidVerdict)
	}
	if strings.TrimSpace(v.ImpactOrRequirement) == "" {
		return fmt.Errorf("%w: violation impact_or_requirement is required", ErrInvalidVerdict)
	}
	return nil
}

// Decision is the categorical outcome of reviewing a single target output.
type Decision string

const (
	DecisionAccept  Decision = "accept"
	DecisionDecline Decision = "decline"
	DecisionRevise  Decision = "revise"
)

// Verdict is the structured output of an evaluation worker.
type Verdict struct {
	Decision  Decision   `json:"decision"`
	Reason    string     `json:"reason"`
	Violation *Violation `json:"violation,omitempty"`
}

func validateVerdict(v Verdict, allowDecline bool) error {
	if strings.TrimSpace(v.Reason) == "" {
		return fmt.Errorf("%w: reason is required", ErrInvalidVerdict)
	}
	switch v.Decision {
	case DecisionAccept:
		if v.Violation != nil {
			return fmt.Errorf("%w: accept verdict must not carry a violation", ErrInvalidVerdict)
		}
		return nil
	case DecisionDecline:
		if !allowDecline {
			return fmt.Errorf("%w: decline decision is not enabled for this stage", ErrInvalidVerdict)
		}
		if v.Violation != nil {
			return fmt.Errorf("%w: decline verdict must not carry a violation", ErrInvalidVerdict)
		}
		return nil
	case DecisionRevise:
		return validateViolation(v.Violation, false)
	default:
		return fmt.Errorf("%w: unknown decision %q", ErrInvalidVerdict, v.Decision)
	}
}

// StageResult passes the aggregate outcomes of a ModelStep to SatisfiedFunc
// so sufficiency is always judged on the whole-stage denominator.
type StageResult struct {
	Accepted     []Item   `json:"accepted"`
	DeclinedKeys []string `json:"declined_keys,omitempty"`
	ExcludedKeys []string `json:"excluded_keys,omitempty"`
}

// Role identifies the orchestrator role for a model invocation.
type Role string

const (
	RoleWorker Role = "worker"
	RoleReview Role = "review"
)

// Image holds raw image bytes and MIME type for multimodal (vision) model inputs
// or standalone image connectors.
type Image struct {
	MIMEType string `json:"mime_type"`
	Data     []byte `json:"data"`
}

// TokenUsage tracks provider token accounting across calls and stages.
type TokenUsage struct {
	InputTokens      int64 `json:"input_tokens,omitempty"`
	OutputTokens     int64 `json:"output_tokens,omitempty"`
	ThoughtTokens    int64 `json:"thought_tokens,omitempty"`
	CacheReadTokens  int64 `json:"cache_read_tokens,omitempty"`
	CacheWriteTokens int64 `json:"cache_write_tokens,omitempty"`
}

// Add accumulates another TokenUsage into u.
func (u *TokenUsage) Add(other TokenUsage) {
	u.InputTokens += other.InputTokens
	u.OutputTokens += other.OutputTokens
	u.ThoughtTokens += other.ThoughtTokens
	u.CacheReadTokens += other.CacheReadTokens
	u.CacheWriteTokens += other.CacheWriteTokens
}

// ModelRequest is the provider-neutral request assembled by Ordo for structured JSON LLM calls.
type ModelRequest struct {
	Role         Role            `json:"role"`
	Stage        string          `json:"stage"`
	TargetKey    string          `json:"target_key,omitempty"`
	Attempt      int             `json:"attempt,omitempty"`
	SystemPrompt string          `json:"system_prompt"`
	Input        json.RawMessage `json:"input"`
	Images       []Image         `json:"-"`
	OutputSchema json.RawMessage `json:"output_schema,omitempty"`
	WebSearch    bool            `json:"web_search,omitempty"`
}

// ModelResponse is the provider-neutral response returned by a Connector.
type ModelResponse struct {
	Output    json.RawMessage `json:"output"`
	RawText   string          `json:"raw_text,omitempty"`
	Citations []string        `json:"citations,omitempty"`
	Usage     TokenUsage      `json:"usage,omitempty"`
	ModelName string          `json:"model_name,omitempty"`
	RequestID string          `json:"request_id,omitempty"`
	ElapsedMS int64           `json:"elapsed_ms,omitempty"`
}

// Connector is the base plugin interface abstracting LLM providers.
type Connector interface {
	Call(ctx context.Context, req ModelRequest) (ModelResponse, error)
}

// ConnectorFunc adapts a function to Connector.
type ConnectorFunc func(ctx context.Context, req ModelRequest) (ModelResponse, error)

// Call invokes f(ctx, req).
func (f ConnectorFunc) Call(ctx context.Context, req ModelRequest) (ModelResponse, error) {
	return f(ctx, req)
}

// InputFunc builds the single input JSON payload for a single-task ModelStep from the shared RunView.
// When both Input and Tasks are omitted on a ModelStep, Ordo runs a single task using run.LastOutput().
type InputFunc func(ctx context.Context, run *RunView) (json.RawMessage, error)

// TasksFunc builds the queue of target Items to execute in parallel for a ModelStep from the shared RunView.
type TasksFunc func(ctx context.Context, run *RunView) ([]Item, error)

// FuncResult is returned by a RunFunc stage registered with AddFunc.
type FuncResult struct {
	Output json.RawMessage
	Done   bool
	Status OutcomeStatus
	Reason string
}

// RunFunc executes deterministic Go logic (pre-processing, aggregation, image generation calls,
// diffing, or final business-data persistence) using the shared RunView.
type RunFunc func(ctx context.Context, run *RunView) (FuncResult, error)

// ValidateInput provides the target input, model output JSON, and web search citation URLs
// to a deterministic ValidateFunc.
type ValidateInput struct {
	Input     json.RawMessage
	Output    json.RawMessage
	Citations []string
}

// ValidateFunc performs deterministic value and citation validation at the LLM output boundary
// (schema structure and types are already verified automatically against OutputSchema).
type ValidateFunc func(ctx context.Context, in ValidateInput) (*Violation, error)

// SatisfiedFunc evaluates whether the aggregate accepted outputs of a ModelStep
// satisfy the stage's business goal (denominator principle).
type SatisfiedFunc func(ctx context.Context, result StageResult) (satisfied bool, reason string, err error)

// RequireAll succeeds only when zero items were excluded (declined items are normal completions).
func RequireAll() SatisfiedFunc {
	return func(_ context.Context, res StageResult) (bool, string, error) {
		if len(res.ExcludedKeys) > 0 {
			return false, fmt.Sprintf("excluded %d required item(s): %s", len(res.ExcludedKeys), strings.Join(res.ExcludedKeys, ", ")), nil
		}
		return true, "all items resolved without exclusion", nil
	}
}

// RequireAtLeast succeeds when at least n items were accepted.
func RequireAtLeast(n int) SatisfiedFunc {
	return func(_ context.Context, res StageResult) (bool, string, error) {
		if len(res.Accepted) < n {
			return false, fmt.Sprintf("accepted %d item(s), need at least %d", len(res.Accepted), n), nil
		}
		return true, fmt.Sprintf("accepted %d item(s) (>= %d)", len(res.Accepted), n), nil
	}
}

// RequireKeys succeeds when every specified target key is present in Accepted.
func RequireKeys(keys ...string) SatisfiedFunc {
	required := append([]string(nil), keys...)
	return func(_ context.Context, res StageResult) (bool, string, error) {
		present := make(map[string]struct{}, len(res.Accepted))
		for _, it := range res.Accepted {
			present[it.Key] = struct{}{}
		}
		var missing []string
		for _, k := range required {
			if _, ok := present[k]; !ok {
				missing = append(missing, k)
			}
		}
		if len(missing) > 0 {
			return false, fmt.Sprintf("missing required key(s): %s", strings.Join(missing, ", ")), nil
		}
		return true, "all required keys accepted", nil
	}
}
