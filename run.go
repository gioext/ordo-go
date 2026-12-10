package ordo

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"sync"
	"time"
)

// WorkflowRun is the complete orchestrator-managed data model for a single workflow execution.
// It serves both as the source for read-only cross-stage lookups (via RunFromContext) and as
// the canonical AI execution log, completely separate from application business data persistence.
type WorkflowRun struct {
	RunID      string           `json:"run_id"`
	StartedAt  time.Time        `json:"started_at"`
	FinishedAt *time.Time       `json:"finished_at,omitempty"`
	Status     OutcomeStatus    `json:"status"`
	Degraded   bool             `json:"degraded,omitempty"`
	SharedCtx  json.RawMessage  `json:"shared_context,omitempty"`
	Input      json.RawMessage  `json:"input"`
	Output     json.RawMessage  `json:"output,omitempty"`
	Reason     string           `json:"reason,omitempty"`
	Error      string           `json:"error,omitempty"`
	Stages     []StageRecord    `json:"stages"`
	Excluded   []ExcludedRecord `json:"excluded,omitempty"`
	TotalUsage TokenUsage       `json:"total_usage"`
}

// StageRecord captures the full execution record of one stage.
type StageRecord struct {
	Name       string          `json:"name"`
	Kind       StageKind       `json:"kind"`
	Goal       string          `json:"goal,omitempty"`
	StartedAt  time.Time       `json:"started_at"`
	FinishedAt *time.Time      `json:"finished_at,omitempty"`
	Status     OutcomeStatus   `json:"status"`
	Input      json.RawMessage `json:"input,omitempty"`
	Output     json.RawMessage `json:"output,omitempty"`
	Items      []ItemRecord    `json:"items,omitempty"`
	Rounds     []ExploreRound  `json:"rounds,omitempty"`
	Reason     string          `json:"reason,omitempty"`
	Error      string          `json:"error,omitempty"`
	Usage      TokenUsage      `json:"usage,omitempty"`
}

// ItemRecord captures the attempts and final status of one target item.
type ItemRecord struct {
	Key           string          `json:"key"`
	Scope         string          `json:"scope"`
	Status        ItemStatus      `json:"status"`
	Input         json.RawMessage `json:"input"`
	Output        json.RawMessage `json:"output,omitempty"`
	Attempts      []AttemptRecord `json:"attempts"`
	Reason        string          `json:"reason,omitempty"`
	LastViolation *Violation      `json:"last_violation,omitempty"`
	Error         string          `json:"error,omitempty"`
}

// AttemptRecord captures one execution and evaluation attempt for a target item.
type AttemptRecord struct {
	Attempt             int             `json:"attempt"`
	Round               int             `json:"round,omitempty"`
	StartedAt           time.Time       `json:"started_at"`
	FinishedAt          time.Time       `json:"finished_at"`
	WorkerOutput        json.RawMessage `json:"worker_output,omitempty"`
	WorkerUsage         TokenUsage      `json:"worker_usage,omitempty"`
	WorkerModel         string          `json:"worker_model,omitempty"`
	WorkerRequestID     string          `json:"worker_request_id,omitempty"`
	WorkerCitations     []string        `json:"worker_citations,omitempty"`
	MechanicalViolation *Violation      `json:"mechanical_violation,omitempty"`
	Verdict             *Verdict        `json:"verdict,omitempty"`
	ReviewUsage         TokenUsage      `json:"review_usage,omitempty"`
	ReviewModel         string          `json:"review_model,omitempty"`
	ReviewRequestID     string          `json:"review_request_id,omitempty"`
	Error               string          `json:"error,omitempty"`
}

// ExploreRound records one round of exploration and its pre-integration coverage evaluation.
type ExploreRound struct {
	Round          int              `json:"round"`
	DispatchedKeys []string         `json:"dispatched_keys"`
	AcceptedCount  int              `json:"accepted_count"`
	DeclinedCount  int              `json:"declined_count,omitempty"`
	ExcludedCount  int              `json:"excluded_count,omitempty"`
	Coverage       *CoverageVerdict `json:"coverage,omitempty"`
	CoverageUsage  TokenUsage       `json:"coverage_usage,omitempty"`
	CoverageModel  string           `json:"coverage_model,omitempty"`
	CoverageError  string           `json:"coverage_error,omitempty"`
	SubStages      []StageRecord    `json:"sub_stages,omitempty"`
}

// EventType identifies structured execution log events emitted by Ordo.
type EventType string

const (
	EventRunStarted        EventType = "run_started"
	EventRunCompleted      EventType = "run_completed"
	EventRunEmpty          EventType = "run_empty"
	EventRunIncomplete     EventType = "run_incomplete"
	EventRunError          EventType = "run_error"
	EventStageStarted      EventType = "stage_started"
	EventStageCompleted    EventType = "stage_completed"
	EventStageIncomplete   EventType = "stage_incomplete"
	EventStageError        EventType = "stage_error"
	EventItemAttempt       EventType = "item_attempt"
	EventItemAccepted      EventType = "item_accepted"
	EventItemDeclined      EventType = "item_declined"
	EventItemExcluded      EventType = "item_excluded"
	EventCoverageEvaluated EventType = "coverage_evaluated"
	EventExploreSupplement EventType = "explore_supplement"
	EventFinalizeChecked   EventType = "finalize_checked"
)

// Event is one structured log record emitted in real time during execution.
type Event struct {
	Timestamp time.Time        `json:"timestamp"`
	RunID     string           `json:"run_id"`
	Type      EventType        `json:"type"`
	Stage     string           `json:"stage,omitempty"`
	StageKind StageKind        `json:"stage_kind,omitempty"`
	TargetKey string           `json:"target_key,omitempty"`
	Round     int              `json:"round,omitempty"`
	Attempt   int              `json:"attempt,omitempty"`
	Status    OutcomeStatus    `json:"status,omitempty"`
	Input     json.RawMessage  `json:"input,omitempty"`
	Output    json.RawMessage  `json:"output,omitempty"`
	Violation *Violation       `json:"violation,omitempty"`
	Verdict   *Verdict         `json:"verdict,omitempty"`
	Coverage  *CoverageVerdict `json:"coverage,omitempty"`
	Usage     *TokenUsage      `json:"usage,omitempty"`
	Reason    string           `json:"reason,omitempty"`
	Error     string           `json:"error,omitempty"`
}

// EventSink receives real-time structured execution events for AI log persistence.
type EventSink interface {
	Emit(ctx context.Context, event Event) error
}

// EventSinkFunc adapts a function to EventSink.
type EventSinkFunc func(ctx context.Context, event Event) error

// Emit calls f(ctx, event).
func (f EventSinkFunc) Emit(ctx context.Context, event Event) error {
	return f(ctx, event)
}

// RunLogSink receives the complete WorkflowRun snapshot when execution ends.
type RunLogSink interface {
	SaveRun(ctx context.Context, run WorkflowRun) error
}

// RunLogSinkFunc adapts a function to RunLogSink.
type RunLogSinkFunc func(ctx context.Context, run WorkflowRun) error

// SaveRun calls f(ctx, run).
func (f RunLogSinkFunc) SaveRun(ctx context.Context, run WorkflowRun) error {
	return f(ctx, run)
}

type jsonlSink struct {
	mu sync.Mutex
	w  io.Writer
}

// NewJSONLSink returns a concurrency-safe EventSink that writes one JSON line per Event to w.
func NewJSONLSink(w io.Writer) EventSink {
	return &jsonlSink{w: w}
}

func (s *jsonlSink) Emit(_ context.Context, event Event) error {
	b, err := json.Marshal(event)
	if err != nil {
		return err
	}
	b = append(b, '\n')
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err = s.w.Write(b)
	return err
}

type runContextKey struct{}

// RunView exposes safe, read-only access to the library-managed WorkflowRun from context.Context.
type RunView struct {
	tracker *runTracker
}

// RunFromContext extracts the read-only RunView attached to ctx during Workflow execution.
func RunFromContext(ctx context.Context) (*RunView, bool) {
	if ctx == nil {
		return nil, false
	}
	v, ok := ctx.Value(runContextKey{}).(*RunView)
	return v, ok && v != nil
}

// RunID returns the unique execution identifier for the active workflow run.
func (v *RunView) RunID() string {
	v.tracker.mu.RLock()
	defer v.tracker.mu.RUnlock()
	return v.tracker.run.RunID
}

// SharedContext returns a clone of the immutable workflow shared context JSON.
func (v *RunView) SharedContext() json.RawMessage {
	v.tracker.mu.RLock()
	defer v.tracker.mu.RUnlock()
	return bytes.Clone(v.tracker.run.SharedCtx)
}

// StageOutput returns a clone of the finalized output JSON for a completed upstream stage.
func (v *RunView) StageOutput(stageName string) (json.RawMessage, bool) {
	v.tracker.mu.RLock()
	defer v.tracker.mu.RUnlock()
	out, ok := v.tracker.stageOutputs[stageName]
	if !ok {
		return nil, false
	}
	return bytes.Clone(out), true
}

// AcceptedItems returns a clone of the accepted items produced by a completed upstream Step or Explore stage.
func (v *RunView) AcceptedItems(stageName string) ([]Item, bool) {
	v.tracker.mu.RLock()
	defer v.tracker.mu.RUnlock()
	items, ok := v.tracker.stageAccepted[stageName]
	if !ok {
		return nil, false
	}
	cp := make([]Item, len(items))
	for i, it := range items {
		cp[i] = Item{Key: it.Key, Payload: bytes.Clone(it.Payload)}
	}
	return cp, true
}

// StageImages returns a clone of generated images (keyed by target key) from a completed upstream stage.
func (v *RunView) StageImages(stageName string) (map[string][]Image, bool) {
	v.tracker.mu.RLock()
	defer v.tracker.mu.RUnlock()
	imgs, ok := v.tracker.stageImages[stageName]
	if !ok {
		return nil, false
	}
	return cloneImageMap(imgs), true
}

// Snapshot returns a deep copy of the current WorkflowRun state.
func (v *RunView) Snapshot() WorkflowRun {
	return v.tracker.snapshot()
}

type runTracker struct {
	mu            sync.RWMutex
	run           WorkflowRun
	stageOutputs  map[string]json.RawMessage
	stageAccepted map[string][]Item
	stageImages   map[string]map[string][]Image
}

func newRunTracker(runID string, sharedCtx, input json.RawMessage) *runTracker {
	return &runTracker{
		run: WorkflowRun{
			RunID:     runID,
			StartedAt: time.Now().UTC(),
			Status:    StatusRunning,
			SharedCtx: bytes.Clone(sharedCtx),
			Input:     bytes.Clone(input),
			Stages:    make([]StageRecord, 0),
		},
		stageOutputs:  make(map[string]json.RawMessage),
		stageAccepted: make(map[string][]Item),
		stageImages:   make(map[string]map[string][]Image),
	}
}

func (t *runTracker) withContext(ctx context.Context) context.Context {
	return context.WithValue(ctx, runContextKey{}, &RunView{tracker: t})
}

func (t *runTracker) recordStage(rec StageRecord, accepted []Item, images map[string][]Image) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.run.Stages = append(t.run.Stages, rec)
	t.run.TotalUsage.Add(rec.Usage)
	if len(rec.Output) > 0 && (rec.Status == StatusCompleted || rec.Status == StatusEmpty) {
		t.stageOutputs[rec.Name] = bytes.Clone(rec.Output)
	}
	if accepted != nil {
		cp := make([]Item, len(accepted))
		for i, it := range accepted {
			cp[i] = Item{Key: it.Key, Payload: bytes.Clone(it.Payload)}
		}
		t.stageAccepted[rec.Name] = cp
	}
	if len(images) > 0 {
		t.stageImages[rec.Name] = cloneImageMap(images)
	}
	for _, it := range rec.Items {
		if it.Status == ItemExcluded {
			t.run.Degraded = true
			t.run.Excluded = append(t.run.Excluded, ExcludedRecord{
				Stage:         rec.Name,
				Key:           it.Key,
				Attempts:      len(it.Attempts),
				Reason:        it.Reason,
				LastViolation: cloneViolation(it.LastViolation),
				Error:         it.Error,
			})
		}
	}
}

func (t *runTracker) finish(status OutcomeStatus, output json.RawMessage, reason, errMsg string) WorkflowRun {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := time.Now().UTC()
	t.run.FinishedAt = &now
	t.run.Status = status
	t.run.Output = bytes.Clone(output)
	t.run.Reason = reason
	t.run.Error = errMsg
	return cloneWorkflowRun(t.run)
}

func (t *runTracker) snapshot() WorkflowRun {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return cloneWorkflowRun(t.run)
}

func cloneWorkflowRun(r WorkflowRun) WorkflowRun {
	b, err := json.Marshal(r)
	if err != nil {
		return r
	}
	var cp WorkflowRun
	if err := json.Unmarshal(b, &cp); err != nil {
		return r
	}
	return cp
}

func cloneViolation(v *Violation) *Violation {
	if v == nil {
		return nil
	}
	cp := *v
	return &cp
}

func cloneImages(imgs []Image) []Image {
	if len(imgs) == 0 {
		return nil
	}
	cp := make([]Image, len(imgs))
	for i, img := range imgs {
		cp[i] = Image{MIMEType: img.MIMEType, Data: bytes.Clone(img.Data)}
	}
	return cp
}

func cloneImageMap(src map[string][]Image) map[string][]Image {
	if len(src) == 0 {
		return nil
	}
	dst := make(map[string][]Image, len(src))
	for k, v := range src {
		dst[k] = cloneImages(v)
	}
	return dst
}
