package ordo

import (
	"bytes"
	"context"
	"encoding/json"
	"sync"
	"time"
)

// RunResult is the single shared data model managed in memory during a workflow execution
// and returned at the end of Run for logging/inspection. Whether and where to persist it
// is entirely up to the application.
type RunResult struct {
	RunID      string          `json:"run_id"`
	StartedAt  time.Time       `json:"started_at"`
	FinishedAt *time.Time      `json:"finished_at,omitempty"`
	Status     OutcomeStatus   `json:"status"`
	Degraded   bool            `json:"degraded,omitempty"`
	SharedCtx  json.RawMessage `json:"shared_context,omitempty"`
	Input      json.RawMessage `json:"input"`
	Output     json.RawMessage `json:"output,omitempty"`
	Reason     string          `json:"reason,omitempty"`
	Error      string          `json:"error,omitempty"`
	TotalUsage TokenUsage      `json:"total_usage"`
	Stages     []StageLog      `json:"stages"`
}

// StageLog records the outcome of one workflow stage and all model executions within it.
type StageLog struct {
	Name         string          `json:"name"`
	Kind         StageKind       `json:"kind"`
	Goal         string          `json:"goal,omitempty"`
	StartedAt    time.Time       `json:"started_at"`
	FinishedAt   *time.Time      `json:"finished_at,omitempty"`
	Status       OutcomeStatus   `json:"status"`
	Input        json.RawMessage `json:"input,omitempty"`
	Output       json.RawMessage `json:"output,omitempty"`
	AcceptedKeys []string        `json:"accepted_keys,omitempty"`
	DeclinedKeys []string        `json:"declined_keys,omitempty"`
	ExcludedKeys []string        `json:"excluded_keys,omitempty"`
	Usage        TokenUsage      `json:"usage,omitempty"`
	Reason       string          `json:"reason,omitempty"`
	Error        string          `json:"error,omitempty"`
	Executions   []ExecutionLog  `json:"executions,omitempty"`
}

// ExecutionLog records one model call or validation attempt under a StageLog.
type ExecutionLog struct {
	Round      int              `json:"round,omitempty"`
	Key        string           `json:"key,omitempty"`
	Attempt    int              `json:"attempt"`
	Role       Role             `json:"role"`
	Model      string           `json:"model,omitempty"`
	RequestID  string           `json:"request_id,omitempty"`
	ElapsedMS  int64            `json:"elapsed_ms,omitempty"`
	StartedAt  time.Time        `json:"started_at"`
	FinishedAt time.Time        `json:"finished_at"`
	Input      json.RawMessage  `json:"input,omitempty"`
	Output     json.RawMessage  `json:"output,omitempty"`
	RawText    string           `json:"raw_text,omitempty"`
	Citations  []string         `json:"citations,omitempty"`
	Usage      TokenUsage       `json:"usage,omitempty"`
	Violation  *Violation       `json:"violation,omitempty"`
	Verdict    *Verdict         `json:"verdict,omitempty"`
	Coverage   *CoverageVerdict `json:"coverage,omitempty"`
	Error      string           `json:"error,omitempty"`
}

type runContextKey struct{}

// RunView exposes safe, read-only access to the shared in-memory workflow model
// so stages can read upstream results without passing raw payloads manually between stages.
type RunView struct {
	tracker *runTracker
}

// RunFromContext extracts the read-only RunView attached to ctx during workflow execution.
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

// Input returns a clone of the initial workflow input JSON.
func (v *RunView) Input() json.RawMessage {
	v.tracker.mu.RLock()
	defer v.tracker.mu.RUnlock()
	return bytes.Clone(v.tracker.run.Input)
}

// SharedContext returns a clone of the immutable workflow shared context JSON.
func (v *RunView) SharedContext() json.RawMessage {
	v.tracker.mu.RLock()
	defer v.tracker.mu.RUnlock()
	return bytes.Clone(v.tracker.run.SharedCtx)
}

// LastOutput returns a clone of the most recent completed stage output,
// or the initial workflow input if no stage has completed yet.
func (v *RunView) LastOutput() json.RawMessage {
	v.tracker.mu.RLock()
	defer v.tracker.mu.RUnlock()
	return bytes.Clone(v.tracker.lastOutput)
}

// Stage returns a copy of the StageLog for a completed upstream stage.
func (v *RunView) Stage(stageName string) (StageLog, bool) {
	v.tracker.mu.RLock()
	defer v.tracker.mu.RUnlock()
	idx, ok := v.tracker.stageIndex[stageName]
	if !ok {
		return StageLog{}, false
	}
	return cloneStageLog(v.tracker.run.Stages[idx]), true
}

// StageOutput returns a clone of the finalized output JSON for a completed upstream stage.
func (v *RunView) StageOutput(stageName string) (json.RawMessage, bool) {
	v.tracker.mu.RLock()
	defer v.tracker.mu.RUnlock()
	idx, ok := v.tracker.stageIndex[stageName]
	if !ok {
		return nil, false
	}
	st := v.tracker.run.Stages[idx]
	if len(st.Output) == 0 || (st.Status != StatusCompleted && st.Status != StatusEmpty) {
		return nil, false
	}
	return bytes.Clone(st.Output), true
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

type runTracker struct {
	mu            sync.RWMutex
	run           RunResult
	lastOutput    json.RawMessage
	stageIndex    map[string]int
	stageAccepted map[string][]Item
}

func newRunTracker(runID string, sharedCtx, input json.RawMessage) *runTracker {
	inCopy := bytes.Clone(input)
	return &runTracker{
		run: RunResult{
			RunID:     runID,
			StartedAt: time.Now().UTC(),
			Status:    StatusRunning,
			SharedCtx: bytes.Clone(sharedCtx),
			Input:     inCopy,
			Stages:    make([]StageLog, 0),
		},
		lastOutput:    bytes.Clone(inCopy),
		stageIndex:    make(map[string]int),
		stageAccepted: make(map[string][]Item),
	}
}

func (t *runTracker) view() *RunView {
	return &RunView{tracker: t}
}

func (t *runTracker) withContext(ctx context.Context) context.Context {
	return context.WithValue(ctx, runContextKey{}, t.view())
}

func (t *runTracker) recordStage(st StageLog, accepted []Item, degraded bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	idx := len(t.run.Stages)
	t.run.Stages = append(t.run.Stages, st)
	t.stageIndex[st.Name] = idx
	t.run.TotalUsage.Add(st.Usage)
	if degraded || len(st.ExcludedKeys) > 0 {
		t.run.Degraded = true
	}
	if len(st.Output) > 0 && (st.Status == StatusCompleted || st.Status == StatusEmpty) {
		t.lastOutput = bytes.Clone(st.Output)
	}
	if accepted != nil {
		cp := make([]Item, len(accepted))
		for i, it := range accepted {
			cp[i] = Item{Key: it.Key, Payload: bytes.Clone(it.Payload)}
		}
		t.stageAccepted[st.Name] = cp
	}
}

func (t *runTracker) finish(status OutcomeStatus, output json.RawMessage, reason, errMsg string) RunResult {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := time.Now().UTC()
	t.run.FinishedAt = &now
	t.run.Status = status
	t.run.Output = bytes.Clone(output)
	t.run.Reason = reason
	t.run.Error = errMsg

	cp := t.run
	cp.SharedCtx = bytes.Clone(t.run.SharedCtx)
	cp.Input = bytes.Clone(t.run.Input)
	cp.Output = bytes.Clone(t.run.Output)
	cp.Stages = make([]StageLog, len(t.run.Stages))
	for i, st := range t.run.Stages {
		cp.Stages[i] = cloneStageLog(st)
	}
	return cp
}

func cloneStageLog(st StageLog) StageLog {
	cp := st
	if st.FinishedAt != nil {
		t := *st.FinishedAt
		cp.FinishedAt = &t
	}
	cp.Input = bytes.Clone(st.Input)
	cp.Output = bytes.Clone(st.Output)
	cp.AcceptedKeys = append([]string(nil), st.AcceptedKeys...)
	cp.DeclinedKeys = append([]string(nil), st.DeclinedKeys...)
	cp.ExcludedKeys = append([]string(nil), st.ExcludedKeys...)
	if len(st.Executions) > 0 {
		cp.Executions = make([]ExecutionLog, len(st.Executions))
		for i, ex := range st.Executions {
			cp.Executions[i] = cloneExecutionLog(ex)
		}
	}
	return cp
}

func cloneExecutionLog(ex ExecutionLog) ExecutionLog {
	cp := ex
	cp.Input = bytes.Clone(ex.Input)
	cp.Output = bytes.Clone(ex.Output)
	cp.Citations = append([]string(nil), ex.Citations...)
	cp.Violation = cloneViolation(ex.Violation)
	if ex.Verdict != nil {
		v := *ex.Verdict
		v.Violation = cloneViolation(ex.Verdict.Violation)
		cp.Verdict = &v
	}
	if ex.Coverage != nil {
		c := *ex.Coverage
		if len(ex.Coverage.Gaps) > 0 {
			c.Gaps = make([]CoverageGap, len(ex.Coverage.Gaps))
			for i, g := range ex.Coverage.Gaps {
				g.Task.Payload = bytes.Clone(g.Task.Payload)
				c.Gaps[i] = g
			}
		}
		cp.Coverage = &c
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
