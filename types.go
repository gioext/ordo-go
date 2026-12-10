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
	// ErrInvalidItem indicates an invalid Item envelope (missing key or invalid payload JSON).
	ErrInvalidItem = errors.New("ordo: invalid item envelope")
	// ErrInvalidVerdict indicates a review verdict violated the fatal-violation contract.
	ErrInvalidVerdict = errors.New("ordo: invalid verdict")
	// ErrInvalidGap indicates a coverage gap violated the required missing-axis contract.
	ErrInvalidGap = errors.New("ordo: invalid coverage gap")
	// ErrDuplicateScope indicates a coverage supplement attempted to reissue an already explored scope.
	ErrDuplicateScope = errors.New("ordo: duplicate exploration scope")
)

type fatalError struct {
	err error
}

func (e *fatalError) Error() string { return e.err.Error() }
func (e *fatalError) Unwrap() error { return e.err }

// Fatal marks an error as an infrastructure-level failure (such as auth failure,
// misconfiguration, or total API/DB outage) that must immediately abort the entire workflow.
// Ordinary non-fatal errors returned for individual items are retried within the item budget
// and skipped (excluded) on exhaustion without stopping the rest of the stage.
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

// IsFatal reports whether err (or any wrapped error in its chain) is marked as a fatal
// infrastructure error via Fatal.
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

func validateItem(label string, item Item) error {
	if strings.TrimSpace(item.Key) == "" {
		return fmt.Errorf("%w: %s: key is required", ErrInvalidItem, label)
	}
	if err := validateJSON(label+" payload", item.Payload); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidItem, err)
	}
	return nil
}

// OutcomeStatus classifies the business outcome of a workflow or stage execution.
// Infrastructure failures are returned as a non-nil error alongside StatusError.
type OutcomeStatus string

const (
	StatusRunning    OutcomeStatus = "running"
	StatusCompleted  OutcomeStatus = "completed"
	StatusEmpty      OutcomeStatus = "empty"
	StatusIncomplete OutcomeStatus = "incomplete"
	StatusError      OutcomeStatus = "error"
)

// StageKind identifies the fixed structural category of a registered stage.
type StageKind string

const (
	StageAction   StageKind = "action"
	StageStep     StageKind = "step"
	StageExplore  StageKind = "explore"
	StageFinalize StageKind = "finalize"
)

// ItemStatus records the final disposition of one target item in a stage.
type ItemStatus string

const (
	ItemAccepted ItemStatus = "accepted"
	ItemDeclined ItemStatus = "declined"
	ItemExcluded ItemStatus = "excluded"
)

// Item is the fixed outer envelope for every distributed target unit.
type Item struct {
	Key     string          `json:"key"`
	Payload json.RawMessage `json:"payload"`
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

// CoverageGap represents a single fatal missing axis returned by a coverage evaluation.
type CoverageGap struct {
	MissingAxis         string `json:"missing_axis"`
	ImpactOrRequirement string `json:"impact_or_requirement"`
	Task                Item   `json:"task"`
}

// CoverageVerdict is the structured output of a pre-integration breadth evaluation.
type CoverageVerdict struct {
	Sufficient bool          `json:"sufficient"`
	Reason     string        `json:"reason"`
	Gaps       []CoverageGap `json:"gaps,omitempty"`
}

func validateCoverageVerdict(v CoverageVerdict) error {
	if strings.TrimSpace(v.Reason) == "" {
		return fmt.Errorf("%w: reason is required", ErrInvalidGap)
	}
	if v.Sufficient {
		if len(v.Gaps) > 0 {
			return fmt.Errorf("%w: sufficient coverage must not return gaps", ErrInvalidGap)
		}
		return nil
	}
	if len(v.Gaps) == 0 {
		return fmt.Errorf("%w: insufficient coverage must return at least one gap", ErrInvalidGap)
	}
	for i, g := range v.Gaps {
		if strings.TrimSpace(g.MissingAxis) == "" {
			return fmt.Errorf("%w: gap[%d] missing_axis is required", ErrInvalidGap, i)
		}
		if strings.TrimSpace(g.ImpactOrRequirement) == "" {
			return fmt.Errorf("%w: gap[%d] impact_or_requirement is required", ErrInvalidGap, i)
		}
		if err := validateItem(fmt.Sprintf("gap[%d].task", i), g.Task); err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidGap, err)
		}
	}
	return nil
}

// ExcludedRecord summarizes a target item that was skipped after exhausting its attempts.
type ExcludedRecord struct {
	Stage         string     `json:"stage"`
	Key           string     `json:"key"`
	Attempts      int        `json:"attempts"`
	Reason        string     `json:"reason"`
	LastViolation *Violation `json:"last_violation,omitempty"`
	Error         string     `json:"error,omitempty"`
}

// StageResult passes the aggregate outcomes of a Step or Explore stage to SatisfiedFunc
// so sufficiency is always judged on the whole-stage denominator.
type StageResult struct {
	Accepted []Item             `json:"accepted"`
	Declined []ItemRecord       `json:"declined,omitempty"`
	Excluded []ItemRecord       `json:"excluded,omitempty"`
	Images   map[string][]Image `json:"-"`
}

// Role identifies the orchestrator role for a model invocation.
type Role string

const (
	RoleWorker   Role = "worker"
	RoleReview   Role = "review"
	RoleCoverage Role = "coverage"
	RoleFinalize Role = "finalize"
)

// ThinkingLevel controls the reasoning intensity requested from a connector.
type ThinkingLevel string

const (
	ThinkingDefault ThinkingLevel = ""
	ThinkingLow     ThinkingLevel = "low"
	ThinkingMedium  ThinkingLevel = "medium"
	ThinkingHigh    ThinkingLevel = "high"
)

func (t ThinkingLevel) isValid() bool {
	switch t {
	case ThinkingDefault, ThinkingLow, ThinkingMedium, ThinkingHigh:
		return true
	default:
		return false
	}
}

// AspectRatio specifies the target aspect ratio for image generation connectors.
type AspectRatio string

const (
	AspectRatioDefault AspectRatio = ""
	AspectRatio16x9    AspectRatio = "16:9"
	AspectRatio2x3     AspectRatio = "2:3"
	AspectRatio1x1     AspectRatio = "1:1"
)

func (a AspectRatio) isValid() bool {
	switch a {
	case AspectRatioDefault, AspectRatio16x9, AspectRatio2x3, AspectRatio1x1:
		return true
	default:
		return false
	}
}

// Image holds raw image bytes and MIME type for multimodal inputs or generated images.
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

// ModelRequest is the provider-neutral request assembled by Ordo.
type ModelRequest struct {
	Role         Role            `json:"role"`
	Stage        string          `json:"stage"`
	TargetKey    string          `json:"target_key,omitempty"`
	Attempt      int             `json:"attempt,omitempty"`
	SystemPrompt string          `json:"system_prompt"`
	Input        json.RawMessage `json:"input"`
	Images       []Image         `json:"-"`
	OutputSchema json.RawMessage `json:"output_schema,omitempty"`
	AspectRatio  AspectRatio     `json:"aspect_ratio,omitempty"`
	Thinking     ThinkingLevel   `json:"thinking,omitempty"`
	WebSearch    bool            `json:"web_search,omitempty"`
}

// ModelResponse is the provider-neutral response returned by a Connector.
type ModelResponse struct {
	Output    json.RawMessage `json:"output"`
	Images    []Image         `json:"-"`
	RawText   string          `json:"raw_text,omitempty"`
	Citations []string        `json:"citations,omitempty"`
	Usage     TokenUsage      `json:"usage,omitempty"`
	ModelName string          `json:"model_name,omitempty"`
	RequestID string          `json:"request_id,omitempty"`
	ElapsedMS int64           `json:"elapsed_ms,omitempty"`
}

// Connector is the base plugin interface abstracting LLM and image generation providers.
type Connector interface {
	Call(ctx context.Context, req ModelRequest) (ModelResponse, error)
}

// ConnectorFunc adapts a function to Connector.
type ConnectorFunc func(ctx context.Context, req ModelRequest) (ModelResponse, error)

// Call invokes f(ctx, req).
func (f ConnectorFunc) Call(ctx context.Context, req ModelRequest) (ModelResponse, error) {
	return f(ctx, req)
}

// ActionResult is returned by an ActionFunc.
type ActionResult struct {
	Output json.RawMessage
	Done   bool
	Status OutcomeStatus
	Reason string
}

// ActionFunc executes deterministic application logic (task decomposition, aggregation,
// diff computation, or final business-data persistence).
type ActionFunc func(ctx context.Context, input json.RawMessage) (ActionResult, error)

// ValidateFunc performs deterministic mechanical validation at the LLM output boundary.
type ValidateFunc func(ctx context.Context, input json.RawMessage, output json.RawMessage, images []Image) (*Violation, error)

// SatisfiedFunc evaluates whether the aggregate accepted outputs of a Step or Explore stage
// satisfy the stage's business goal (denominator principle).
type SatisfiedFunc func(ctx context.Context, result StageResult) (satisfied bool, reason string, err error)

// SelectInputFunc optionally transforms or extracts a minimal input payload for a stage
// using the previous stage output and RunFromContext(ctx).
type SelectInputFunc func(ctx context.Context, prev json.RawMessage) (json.RawMessage, error)

// SelectImagesFunc optionally attaches reference images for a target item.
type SelectImagesFunc func(ctx context.Context, key string, payload json.RawMessage) ([]Image, error)

// RequireAll succeeds only when zero items were excluded (declined items are normal completions).
func RequireAll() SatisfiedFunc {
	return func(_ context.Context, res StageResult) (bool, string, error) {
		if len(res.Excluded) > 0 {
			keys := make([]string, len(res.Excluded))
			for i, ex := range res.Excluded {
				keys[i] = ex.Key
			}
			return false, fmt.Sprintf("excluded %d required item(s): %s", len(res.Excluded), strings.Join(keys, ", ")), nil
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
