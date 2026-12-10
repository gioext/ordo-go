package ordo

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/gioext/ordo-go/internal/budget"
	"github.com/gioext/ordo-go/internal/pool"
)

type registeredStage struct {
	name     string
	kind     StageKind
	action   ActionFunc
	step     *Step
	explore  *compiledExplore
	finalize *Finalize
}

type runContext struct {
	cfg       config
	runID     string
	sharedCtx json.RawMessage
	tracker   *runTracker
	budget    *budget.Tracker
	pool      *pool.Shared
}

func (rc *runContext) emit(ctx context.Context, ev Event) error {
	if rc.cfg.eventSink == nil {
		return nil
	}
	ev.Timestamp = time.Now().UTC()
	ev.RunID = rc.runID
	if err := rc.cfg.eventSink.Emit(ctx, ev); err != nil {
		return Fatal(fmt.Errorf("event sink emit %s: %w", ev.Type, err))
	}
	return nil
}

func (o *Ordo) executeRun(ctx context.Context, runID string, input json.RawMessage) (WorkflowRun, error) {
	tracker := newRunTracker(runID, o.cfg.sharedContext, input)
	rc := &runContext{
		cfg:       o.cfg,
		runID:     runID,
		sharedCtx: bytes.Clone(o.cfg.sharedContext),
		tracker:   tracker,
		budget:    budget.New(),
		pool:      pool.New(o.cfg.parallelism),
	}

	runCtx := tracker.withContext(ctx)

	finish := func(status OutcomeStatus, output json.RawMessage, reason string, runErr error) (WorkflowRun, error) {
		errMsg := ""
		if runErr != nil {
			errMsg = runErr.Error()
		}
		finalRun := tracker.finish(status, output, reason, errMsg)

		evType := EventRunCompleted
		switch status {
		case StatusEmpty:
			evType = EventRunEmpty
		case StatusIncomplete:
			evType = EventRunIncomplete
		case StatusError:
			evType = EventRunError
		}
		if o.cfg.eventSink != nil {
			if emitErr := o.cfg.eventSink.Emit(runCtx, Event{
				Timestamp: time.Now().UTC(),
				RunID:     runID,
				Type:      evType,
				Status:    status,
				Output:    bytes.Clone(output),
				Usage:     &finalRun.TotalUsage,
				Reason:    reason,
				Error:     errMsg,
			}); emitErr != nil && runErr == nil {
				runErr = Fatal(fmt.Errorf("event sink emit %s: %w", evType, emitErr))
				finalRun.Status = StatusError
				finalRun.Error = runErr.Error()
			}
		}
		if o.cfg.runLogSink != nil {
			if saveErr := o.cfg.runLogSink.SaveRun(runCtx, finalRun); saveErr != nil && runErr == nil {
				runErr = Fatal(fmt.Errorf("run log sink save: %w", saveErr))
				finalRun.Status = StatusError
				finalRun.Error = runErr.Error()
			}
		}
		return finalRun, runErr
	}

	if err := rc.emit(runCtx, Event{
		Type:   EventRunStarted,
		Status: StatusRunning,
		Input:  bytes.Clone(input),
	}); err != nil {
		return finish(StatusError, nil, "event sink failed on start", err)
	}

	current := bytes.Clone(input)
	lastReason := "workflow completed"

	for _, st := range o.stages {
		if err := runCtx.Err(); err != nil {
			return finish(StatusError, current, "context canceled", err)
		}

		switch st.kind {
		case StageAction:
			started := time.Now().UTC()
			if err := rc.emit(runCtx, Event{
				Type:      EventStageStarted,
				Stage:     st.name,
				StageKind: StageAction,
				Input:     bytes.Clone(current),
			}); err != nil {
				return finish(StatusError, current, "event sink failed", err)
			}

			res, err := st.action(runCtx, bytes.Clone(current))
			now := time.Now().UTC()
			rec := StageRecord{
				Name:       st.name,
				Kind:       StageAction,
				StartedAt:  started,
				FinishedAt: &now,
				Input:      bytes.Clone(current),
			}
			if err != nil {
				rec.Status = StatusError
				rec.Error = err.Error()
				tracker.recordStage(rec, nil, nil)
				_ = rc.emit(runCtx, Event{
					Type:      EventStageError,
					Stage:     st.name,
					StageKind: StageAction,
					Status:    StatusError,
					Error:     err.Error(),
				})
				return finish(StatusError, current, fmt.Sprintf("action %q failed", st.name), err)
			}

			out := res.Output
			if len(out) == 0 {
				out = bytes.Clone(current)
			}
			if err := validateJSON("action "+st.name+" output", out); err != nil {
				rec.Status = StatusError
				rec.Error = err.Error()
				tracker.recordStage(rec, nil, nil)
				return finish(StatusError, current, "invalid action output JSON", err)
			}

			status := StatusCompleted
			if res.Done && res.Status != "" {
				status = res.Status
			}
			reason := strings.TrimSpace(res.Reason)
			if reason == "" {
				reason = "action completed"
			}
			rec.Status = status
			rec.Output = bytes.Clone(out)
			rec.Reason = reason
			tracker.recordStage(rec, nil, nil)

			if err := rc.emit(runCtx, Event{
				Type:      EventStageCompleted,
				Stage:     st.name,
				StageKind: StageAction,
				Status:    status,
				Output:    bytes.Clone(out),
				Reason:    reason,
			}); err != nil {
				return finish(StatusError, out, "event sink failed", err)
			}

			current = out
			lastReason = reason

			if res.Done {
				if status == StatusIncomplete {
					return finish(StatusIncomplete, current, reason, nil)
				}
				if status == StatusEmpty {
					return finish(StatusEmpty, current, reason, nil)
				}
				return finish(StatusCompleted, current, reason, nil)
			}

		case StageStep:
			exec, err := executeStep(runCtx, rc, st.step, current, 0, false)
			tracker.recordStage(exec.record, exec.accepted, exec.images)
			if err != nil {
				_ = rc.emit(runCtx, Event{
					Type:      EventStageError,
					Stage:     st.name,
					StageKind: StageStep,
					Status:    StatusError,
					Error:     err.Error(),
				})
				return finish(StatusError, current, fmt.Sprintf("step %q failed", st.name), err)
			}
			lastReason = exec.record.Reason
			switch exec.record.Status {
			case StatusEmpty:
				return finish(StatusEmpty, exec.record.Output, exec.record.Reason, nil)
			case StatusIncomplete:
				return finish(StatusIncomplete, exec.record.Output, exec.record.Reason, nil)
			default:
				current = exec.record.Output
			}

		case StageExplore:
			exec, err := executeExplore(runCtx, rc, st.explore, current)
			tracker.recordStage(exec.record, exec.accepted, exec.images)
			if err != nil {
				_ = rc.emit(runCtx, Event{
					Type:      EventStageError,
					Stage:     st.name,
					StageKind: StageExplore,
					Status:    StatusError,
					Error:     err.Error(),
				})
				return finish(StatusError, current, fmt.Sprintf("explore %q failed", st.name), err)
			}
			lastReason = exec.record.Reason
			switch exec.record.Status {
			case StatusEmpty:
				return finish(StatusEmpty, exec.record.Output, exec.record.Reason, nil)
			case StatusIncomplete:
				return finish(StatusIncomplete, exec.record.Output, exec.record.Reason, nil)
			default:
				current = exec.record.Output
			}

		case StageFinalize:
			rec, err := executeFinalize(runCtx, rc, st.finalize, current)
			tracker.recordStage(rec, nil, nil)
			if err != nil {
				_ = rc.emit(runCtx, Event{
					Type:      EventStageError,
					Stage:     st.name,
					StageKind: StageFinalize,
					Status:    StatusError,
					Error:     err.Error(),
				})
				return finish(StatusError, current, fmt.Sprintf("finalize %q failed", st.name), err)
			}
			lastReason = rec.Reason
			if rec.Status == StatusIncomplete {
				return finish(StatusIncomplete, rec.Output, rec.Reason, nil)
			}
			current = rec.Output
		}
	}

	return finish(StatusCompleted, current, lastReason, nil)
}

func splitItems(raw json.RawMessage) ([]Item, bool, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '[' {
		return nil, false, nil
	}
	var items []Item
	if err := json.Unmarshal(trimmed, &items); err != nil {
		return nil, false, fmt.Errorf("%w: decode item array: %v", ErrInvalidItem, err)
	}
	for i, it := range items {
		if err := validateItem(fmt.Sprintf("item[%d]", i), it); err != nil {
			return nil, false, err
		}
	}
	return items, true, nil
}

type stepExecution struct {
	record   StageRecord
	accepted []Item
	declined []ItemRecord
	excluded []ItemRecord
	images   map[string][]Image
	isArray  bool
}

func executeStep(
	ctx context.Context,
	rc *runContext,
	s *Step,
	input json.RawMessage,
	round int,
	inExplore bool,
) (stepExecution, error) {
	started := time.Now().UTC()
	rec := StageRecord{
		Name:      s.Name,
		Kind:      StageStep,
		Goal:      s.Goal,
		StartedAt: started,
		Input:     bytes.Clone(input),
	}

	if err := rc.emit(ctx, Event{
		Type:      EventStageStarted,
		Stage:     s.Name,
		StageKind: StageStep,
		Round:     round,
		Input:     bytes.Clone(input),
	}); err != nil {
		return stepExecution{}, err
	}

	stageInput := input
	if s.SelectInput != nil {
		selected, err := s.SelectInput(ctx, bytes.Clone(input))
		if err != nil {
			now := time.Now().UTC()
			rec.FinishedAt = &now
			rec.Status = StatusError
			rec.Error = err.Error()
			return stepExecution{record: rec}, err
		}
		if err := validateJSON("step "+s.Name+" selected input", selected); err != nil {
			now := time.Now().UTC()
			rec.FinishedAt = &now
			rec.Status = StatusError
			rec.Error = err.Error()
			return stepExecution{record: rec}, err
		}
		stageInput = selected
		rec.Input = bytes.Clone(stageInput)
	}

	items, isArray, err := splitItems(stageInput)
	if err != nil {
		now := time.Now().UTC()
		rec.FinishedAt = &now
		rec.Status = StatusError
		rec.Error = err.Error()
		return stepExecution{record: rec}, err
	}

	if isArray && len(items) == 0 {
		now := time.Now().UTC()
		rec.FinishedAt = &now
		rec.Status = StatusEmpty
		rec.Output = json.RawMessage("[]")
		rec.Reason = "empty item input"
		if err := rc.emit(ctx, Event{
			Type:      EventStageCompleted,
			Stage:     s.Name,
			StageKind: StageStep,
			Round:     round,
			Status:    StatusEmpty,
			Output:    rec.Output,
			Reason:    rec.Reason,
		}); err != nil {
			return stepExecution{}, err
		}
		return stepExecution{
			record:   rec,
			accepted: []Item{},
			isArray:  true,
		}, nil
	}

	if !isArray {
		items = []Item{{Key: s.Name, Payload: bytes.Clone(stageInput)}}
	}

	workerSysPrompt := buildSystemPrompt(RoleWorker, s.Goal, s.Instruction, rc.sharedCtx, s.StageContext, false)
	var reviewSysPrompt string
	var reviewSchema json.RawMessage
	if s.Review != nil {
		reviewSysPrompt = buildSystemPrompt(RoleReview, s.Goal, s.Review.Criteria, rc.sharedCtx, s.StageContext, s.Review.AllowDecline)
		reviewSchema = verdictOutputSchema(s.Review.AllowDecline)
	}

	itemRecords := make([]ItemRecord, len(items))
	itemImages := make([][]Image, len(items))

	err = rc.pool.Run(ctx, len(items), func(workerCtx context.Context, idx int) error {
		ir, imgs, fatalErr := runStepItem(
			workerCtx,
			rc,
			s,
			items[idx],
			round,
			workerSysPrompt,
			reviewSysPrompt,
			reviewSchema,
		)
		itemRecords[idx] = ir
		itemImages[idx] = imgs
		return fatalErr
	})
	if err != nil {
		now := time.Now().UTC()
		rec.FinishedAt = &now
		rec.Status = StatusError
		rec.Error = err.Error()
		rec.Items = itemRecords
		for _, ir := range itemRecords {
			for _, a := range ir.Attempts {
				rec.Usage.Add(a.WorkerUsage)
				rec.Usage.Add(a.ReviewUsage)
			}
		}
		return stepExecution{record: rec, isArray: isArray}, err
	}

	var (
		accepted []Item
		declined []ItemRecord
		excluded []ItemRecord
		imgMap   = make(map[string][]Image)
	)
	for i, ir := range itemRecords {
		for _, a := range ir.Attempts {
			rec.Usage.Add(a.WorkerUsage)
			rec.Usage.Add(a.ReviewUsage)
		}
		switch ir.Status {
		case ItemAccepted:
			accepted = append(accepted, Item{Key: ir.Key, Payload: bytes.Clone(ir.Output)})
			if len(itemImages[i]) > 0 {
				imgMap[ir.Key] = cloneImages(itemImages[i])
			}
		case ItemDeclined:
			declined = append(declined, ir)
		case ItemExcluded:
			excluded = append(excluded, ir)
		}
	}
	if accepted == nil {
		accepted = []Item{}
	}

	rec.Items = itemRecords

	satisfied := true
	reason := "stage completed"
	if !inExplore {
		check := s.Satisfied
		if check == nil {
			check = RequireAtLeast(1)
		}
		ok, r, checkErr := check(ctx, StageResult{
			Accepted: accepted,
			Declined: declined,
			Excluded: excluded,
			Images:   cloneImageMap(imgMap),
		})
		if checkErr != nil {
			now := time.Now().UTC()
			rec.FinishedAt = &now
			rec.Status = StatusError
			rec.Error = checkErr.Error()
			return stepExecution{record: rec, isArray: isArray}, checkErr
		}
		satisfied = ok
		if strings.TrimSpace(r) != "" {
			reason = r
		}
	}

	now := time.Now().UTC()
	rec.FinishedAt = &now
	rec.Reason = reason

	if !satisfied {
		rec.Status = StatusIncomplete
		if err := rc.emit(ctx, Event{
			Type:      EventStageIncomplete,
			Stage:     s.Name,
			StageKind: StageStep,
			Round:     round,
			Status:    StatusIncomplete,
			Reason:    reason,
			Usage:     &rec.Usage,
		}); err != nil {
			return stepExecution{}, err
		}
		return stepExecution{
			record:   rec,
			accepted: accepted,
			declined: declined,
			excluded: excluded,
			images:   imgMap,
			isArray:  isArray,
		}, nil
	}

	if isArray {
		outBytes, mErr := json.Marshal(accepted)
		if mErr != nil {
			rec.Status = StatusError
			rec.Error = mErr.Error()
			return stepExecution{record: rec, isArray: true}, mErr
		}
		rec.Output = outBytes
	} else if len(accepted) > 0 {
		rec.Output = bytes.Clone(accepted[0].Payload)
	} else {
		rec.Output = json.RawMessage("null")
	}

	rec.Status = StatusCompleted
	if err := rc.emit(ctx, Event{
		Type:      EventStageCompleted,
		Stage:     s.Name,
		StageKind: StageStep,
		Round:     round,
		Status:    StatusCompleted,
		Output:    bytes.Clone(rec.Output),
		Reason:    reason,
		Usage:     &rec.Usage,
	}); err != nil {
		return stepExecution{}, err
	}

	return stepExecution{
		record:   rec,
		accepted: accepted,
		declined: declined,
		excluded: excluded,
		images:   imgMap,
		isArray:  isArray,
	}, nil
}

func runStepItem(
	ctx context.Context,
	rc *runContext,
	s *Step,
	item Item,
	round int,
	workerSysPrompt string,
	reviewSysPrompt string,
	reviewSchema json.RawMessage,
) (ItemRecord, []Image, error) {
	ir := ItemRecord{
		Key:      item.Key,
		Scope:    s.AttemptScope,
		Input:    bytes.Clone(item.Payload),
		Attempts: make([]AttemptRecord, 0, s.MaxAttempts),
	}

	var (
		refImages []Image
		corr      *correctionPayload
		lastErr   string
		lastViol  *Violation
	)

	if s.SelectImages != nil {
		imgs, err := s.SelectImages(ctx, item.Key, bytes.Clone(item.Payload))
		if err != nil {
			if IsFatal(err) || ctx.Err() != nil {
				return ir, nil, err
			}
			ir.Status = ItemExcluded
			ir.Reason = "failed to prepare reference images"
			ir.Error = err.Error()
			if emitErr := rc.emit(ctx, Event{
				Type:      EventItemExcluded,
				Stage:     s.Name,
				TargetKey: item.Key,
				Round:     round,
				Reason:    ir.Reason,
				Error:     ir.Error,
			}); emitErr != nil {
				return ir, nil, emitErr
			}
			return ir, nil, nil
		}
		refImages = imgs
	}

	for {
		if err := ctx.Err(); err != nil {
			return ir, nil, err
		}

		attempt, ok := rc.budget.TryConsume(s.AttemptScope, item.Key, s.MaxAttempts)
		if !ok {
			ir.Status = ItemExcluded
			ir.LastViolation = cloneViolation(lastViol)
			ir.Error = lastErr
			if lastViol != nil {
				ir.Reason = fmt.Sprintf("exhausted %d attempts: %s at %s: %s", s.MaxAttempts, lastViol.Kind, lastViol.Location, lastViol.ImpactOrRequirement)
			} else if lastErr != "" {
				ir.Reason = fmt.Sprintf("exhausted %d attempts due to item error: %s", s.MaxAttempts, lastErr)
			} else {
				ir.Reason = fmt.Sprintf("attempt budget already exhausted (%d/%d)", rc.budget.Count(s.AttemptScope, item.Key), s.MaxAttempts)
			}
			if emitErr := rc.emit(ctx, Event{
				Type:      EventItemExcluded,
				Stage:     s.Name,
				TargetKey: item.Key,
				Round:     round,
				Attempt:   len(ir.Attempts),
				Violation: cloneViolation(lastViol),
				Reason:    ir.Reason,
				Error:     ir.Error,
			}); emitErr != nil {
				return ir, nil, emitErr
			}
			return ir, nil, nil
		}

		attemptRec := AttemptRecord{
			Attempt:   attempt,
			Round:     round,
			StartedAt: time.Now().UTC(),
		}

		workerInput, err := buildWorkerInput(item.Key, item.Payload, corr)
		if err != nil {
			return ir, nil, Fatal(fmt.Errorf("stage %q item %q build input: %w", s.Name, item.Key, err))
		}

		workerCtx, workerCancel := context.WithTimeout(ctx, s.CallTimeout)
		req := ModelRequest{
			Role:         RoleWorker,
			Stage:        s.Name,
			TargetKey:    item.Key,
			Attempt:      attempt,
			SystemPrompt: workerSysPrompt,
			Input:        workerInput,
			Images:       cloneImages(refImages),
			OutputSchema: bytes.Clone(s.OutputSchema),
			AspectRatio:  s.AspectRatio,
			Thinking:     s.Thinking,
			WebSearch:    s.WebSearch,
		}

		resp, callErr := s.Connector.Call(workerCtx, req)
		workerCancel()
		if callErr != nil {
			attemptRec.FinishedAt = time.Now().UTC()
			attemptRec.Error = callErr.Error()
			ir.Attempts = append(ir.Attempts, attemptRec)
			if IsFatal(callErr) || ctx.Err() != nil {
				return ir, nil, callErr
			}
			lastErr = callErr.Error()
			lastViol = nil
			corr = nil
			if emitErr := rc.emit(ctx, Event{
				Type:      EventItemAttempt,
				Stage:     s.Name,
				TargetKey: item.Key,
				Round:     round,
				Attempt:   attempt,
				Error:     lastErr,
			}); emitErr != nil {
				return ir, nil, emitErr
			}
			continue
		}

		attemptRec.WorkerOutput = bytes.Clone(resp.Output)
		attemptRec.WorkerUsage = resp.Usage
		attemptRec.WorkerModel = resp.ModelName
		attemptRec.WorkerRequestID = resp.RequestID
		attemptRec.WorkerCitations = append([]string(nil), resp.Citations...)

		if jsonErr := validateJSON("worker output", resp.Output); jsonErr != nil {
			attemptRec.FinishedAt = time.Now().UTC()
			attemptRec.Error = jsonErr.Error()
			ir.Attempts = append(ir.Attempts, attemptRec)
			lastErr = jsonErr.Error()
			lastViol = &Violation{
				Kind:                ViolationMechanical,
				Location:            "response",
				ImpactOrRequirement: "Output must be valid JSON matching the requested schema.",
			}
			corr = &correctionPayload{
				Attempt:             attempt + 1,
				Kind:                lastViol.Kind,
				Location:            lastViol.Location,
				ImpactOrRequirement: lastViol.ImpactOrRequirement,
			}
			if emitErr := rc.emit(ctx, Event{
				Type:      EventItemAttempt,
				Stage:     s.Name,
				TargetKey: item.Key,
				Round:     round,
				Attempt:   attempt,
				Violation: cloneViolation(lastViol),
				Error:     lastErr,
				Usage:     &resp.Usage,
			}); emitErr != nil {
				return ir, nil, emitErr
			}
			continue
		}

		if s.Validate != nil {
			viol, vErr := s.Validate(ctx, bytes.Clone(item.Payload), bytes.Clone(resp.Output), cloneImages(resp.Images))
			if vErr != nil {
				attemptRec.FinishedAt = time.Now().UTC()
				attemptRec.Error = vErr.Error()
				ir.Attempts = append(ir.Attempts, attemptRec)
				if IsFatal(vErr) || ctx.Err() != nil {
					return ir, nil, vErr
				}
				lastErr = vErr.Error()
				lastViol = nil
				corr = nil
				continue
			}
			if viol != nil {
				v := normalizeMechanicalViolation(viol)
				attemptRec.MechanicalViolation = cloneViolation(&v)
				attemptRec.FinishedAt = time.Now().UTC()
				ir.Attempts = append(ir.Attempts, attemptRec)
				lastViol = &v
				lastErr = ""
				corr = &correctionPayload{
					Attempt:             attempt + 1,
					Kind:                v.Kind,
					Location:            v.Location,
					ImpactOrRequirement: v.ImpactOrRequirement,
					PreviousOutput:      bytes.Clone(resp.Output),
				}
				if emitErr := rc.emit(ctx, Event{
					Type:      EventItemAttempt,
					Stage:     s.Name,
					TargetKey: item.Key,
					Round:     round,
					Attempt:   attempt,
					Output:    bytes.Clone(resp.Output),
					Violation: cloneViolation(&v),
					Usage:     &resp.Usage,
				}); emitErr != nil {
					return ir, nil, emitErr
				}
				continue
			}
		}

		if s.Review == nil {
			attemptRec.FinishedAt = time.Now().UTC()
			ir.Attempts = append(ir.Attempts, attemptRec)
			ir.Status = ItemAccepted
			ir.Output = bytes.Clone(resp.Output)
			ir.Reason = "passed mechanical validation"
			if emitErr := rc.emit(ctx, Event{
				Type:      EventItemAccepted,
				Stage:     s.Name,
				TargetKey: item.Key,
				Round:     round,
				Attempt:   attempt,
				Output:    bytes.Clone(resp.Output),
				Reason:    ir.Reason,
				Usage:     &resp.Usage,
			}); emitErr != nil {
				return ir, nil, emitErr
			}
			return ir, resp.Images, nil
		}

		reviewInput, err := buildReviewInput(item.Key, item.Payload, resp.Output)
		if err != nil {
			return ir, nil, Fatal(fmt.Errorf("stage %q item %q build review input: %w", s.Name, item.Key, err))
		}
		reviewImages := make([]Image, 0, len(resp.Images)+len(refImages))
		reviewImages = append(reviewImages, cloneImages(resp.Images)...)
		reviewImages = append(reviewImages, cloneImages(refImages)...)

		reviewCtx, reviewCancel := context.WithTimeout(ctx, s.Review.CallTimeout)
		reviewResp, reviewErr := s.Review.Connector.Call(reviewCtx, ModelRequest{
			Role:         RoleReview,
			Stage:        s.Name,
			TargetKey:    item.Key,
			Attempt:      attempt,
			SystemPrompt: reviewSysPrompt,
			Input:        reviewInput,
			Images:       reviewImages,
			OutputSchema: bytes.Clone(reviewSchema),
			Thinking:     s.Review.Thinking,
		})
		reviewCancel()

		if reviewErr != nil {
			attemptRec.FinishedAt = time.Now().UTC()
			attemptRec.Error = reviewErr.Error()
			ir.Attempts = append(ir.Attempts, attemptRec)
			if IsFatal(reviewErr) || ctx.Err() != nil {
				return ir, nil, reviewErr
			}
			lastErr = reviewErr.Error()
			lastViol = nil
			corr = nil
			if emitErr := rc.emit(ctx, Event{
				Type:      EventItemAttempt,
				Stage:     s.Name,
				TargetKey: item.Key,
				Round:     round,
				Attempt:   attempt,
				Error:     lastErr,
			}); emitErr != nil {
				return ir, nil, emitErr
			}
			continue
		}

		attemptRec.ReviewUsage = reviewResp.Usage
		attemptRec.ReviewModel = reviewResp.ModelName
		attemptRec.ReviewRequestID = reviewResp.RequestID

		verdict, decodeErr := decodeVerdict(reviewResp.Output, s.Review.AllowDecline)
		if decodeErr != nil {
			attemptRec.FinishedAt = time.Now().UTC()
			attemptRec.Error = decodeErr.Error()
			ir.Attempts = append(ir.Attempts, attemptRec)
			lastErr = decodeErr.Error()
			lastViol = nil
			corr = nil
			if emitErr := rc.emit(ctx, Event{
				Type:      EventItemAttempt,
				Stage:     s.Name,
				TargetKey: item.Key,
				Round:     round,
				Attempt:   attempt,
				Error:     lastErr,
				Usage:     &reviewResp.Usage,
			}); emitErr != nil {
				return ir, nil, emitErr
			}
			continue
		}

		attemptRec.Verdict = &verdict
		attemptRec.FinishedAt = time.Now().UTC()
		ir.Attempts = append(ir.Attempts, attemptRec)

		combinedUsage := resp.Usage
		combinedUsage.Add(reviewResp.Usage)

		switch verdict.Decision {
		case DecisionAccept:
			ir.Status = ItemAccepted
			ir.Output = bytes.Clone(resp.Output)
			ir.Reason = verdict.Reason
			if emitErr := rc.emit(ctx, Event{
				Type:      EventItemAccepted,
				Stage:     s.Name,
				TargetKey: item.Key,
				Round:     round,
				Attempt:   attempt,
				Output:    bytes.Clone(resp.Output),
				Verdict:   &verdict,
				Reason:    verdict.Reason,
				Usage:     &combinedUsage,
			}); emitErr != nil {
				return ir, nil, emitErr
			}
			return ir, resp.Images, nil

		case DecisionDecline:
			ir.Status = ItemDeclined
			ir.Output = bytes.Clone(resp.Output)
			ir.Reason = verdict.Reason
			if emitErr := rc.emit(ctx, Event{
				Type:      EventItemDeclined,
				Stage:     s.Name,
				TargetKey: item.Key,
				Round:     round,
				Attempt:   attempt,
				Output:    bytes.Clone(resp.Output),
				Verdict:   &verdict,
				Reason:    verdict.Reason,
				Usage:     &combinedUsage,
			}); emitErr != nil {
				return ir, nil, emitErr
			}
			return ir, nil, nil

		case DecisionRevise:
			v := *verdict.Violation
			lastViol = &v
			lastErr = ""
			corr = &correctionPayload{
				Attempt:             attempt + 1,
				Kind:                v.Kind,
				Location:            v.Location,
				ImpactOrRequirement: v.ImpactOrRequirement,
				PreviousOutput:      bytes.Clone(resp.Output),
			}
			if emitErr := rc.emit(ctx, Event{
				Type:      EventItemAttempt,
				Stage:     s.Name,
				TargetKey: item.Key,
				Round:     round,
				Attempt:   attempt,
				Output:    bytes.Clone(resp.Output),
				Verdict:   &verdict,
				Violation: cloneViolation(&v),
				Reason:    verdict.Reason,
				Usage:     &combinedUsage,
			}); emitErr != nil {
				return ir, nil, emitErr
			}
		}
	}
}

func normalizeMechanicalViolation(v *Violation) Violation {
	res := *v
	if !res.Kind.isValid() {
		res.Kind = ViolationMechanical
	}
	if strings.TrimSpace(res.Location) == "" {
		res.Location = "output"
	}
	if strings.TrimSpace(res.ImpactOrRequirement) == "" {
		res.ImpactOrRequirement = "mechanical validation failed"
	}
	return res
}

func executeFinalize(
	ctx context.Context,
	rc *runContext,
	f *Finalize,
	input json.RawMessage,
) (StageRecord, error) {
	started := time.Now().UTC()
	rec := StageRecord{
		Name:      f.Name,
		Kind:      StageFinalize,
		Goal:      f.Goal,
		StartedAt: started,
		Input:     bytes.Clone(input),
	}

	if err := rc.emit(ctx, Event{
		Type:      EventStageStarted,
		Stage:     f.Name,
		StageKind: StageFinalize,
		Input:     bytes.Clone(input),
	}); err != nil {
		return rec, err
	}

	stageInput := input
	if f.SelectInput != nil {
		selected, err := f.SelectInput(ctx, bytes.Clone(input))
		if err != nil {
			now := time.Now().UTC()
			rec.FinishedAt = &now
			rec.Status = StatusError
			rec.Error = err.Error()
			return rec, err
		}
		if err := validateJSON("finalize "+f.Name+" selected input", selected); err != nil {
			now := time.Now().UTC()
			rec.FinishedAt = &now
			rec.Status = StatusError
			rec.Error = err.Error()
			return rec, err
		}
		stageInput = selected
		rec.Input = bytes.Clone(stageInput)
	}

	sysPrompt := buildSystemPrompt(RoleFinalize, f.Goal, f.Instruction, rc.sharedCtx, f.StageContext, false)
	finInput, err := buildFinalizeInput(stageInput)
	if err != nil {
		now := time.Now().UTC()
		rec.FinishedAt = &now
		rec.Status = StatusError
		rec.Error = err.Error()
		return rec, err
	}

	attemptRec := AttemptRecord{
		Attempt:   1,
		StartedAt: time.Now().UTC(),
	}

	callCtx, cancel := context.WithTimeout(ctx, f.CallTimeout)
	resp, callErr := f.Connector.Call(callCtx, ModelRequest{
		Role:         RoleFinalize,
		Stage:        f.Name,
		TargetKey:    f.Name,
		Attempt:      1,
		SystemPrompt: sysPrompt,
		Input:        finInput,
		OutputSchema: bytes.Clone(f.OutputSchema),
		Thinking:     f.Thinking,
	})
	cancel()
	if callErr != nil {
		now := time.Now().UTC()
		attemptRec.FinishedAt = now
		attemptRec.Error = callErr.Error()
		rec.FinishedAt = &now
		rec.Items = []ItemRecord{{
			Key:      f.Name,
			Scope:    f.Name,
			Status:   ItemExcluded,
			Input:    bytes.Clone(stageInput),
			Attempts: []AttemptRecord{attemptRec},
			Error:    callErr.Error(),
		}}
		if IsFatal(callErr) || ctx.Err() != nil {
			rec.Status = StatusError
			rec.Error = callErr.Error()
			return rec, callErr
		}
		rec.Status = StatusIncomplete
		rec.Reason = fmt.Sprintf("final polish failed: %s", callErr.Error())
		if emitErr := rc.emit(ctx, Event{
			Type:      EventFinalizeChecked,
			Stage:     f.Name,
			StageKind: StageFinalize,
			Status:    StatusIncomplete,
			Reason:    rec.Reason,
			Error:     callErr.Error(),
		}); emitErr != nil {
			return rec, emitErr
		}
		return rec, nil
	}

	attemptRec.WorkerOutput = bytes.Clone(resp.Output)
	attemptRec.WorkerUsage = resp.Usage
	attemptRec.WorkerModel = resp.ModelName
	attemptRec.WorkerRequestID = resp.RequestID
	rec.Usage.Add(resp.Usage)

	if jsonErr := validateJSON("finalize output", resp.Output); jsonErr != nil {
		now := time.Now().UTC()
		attemptRec.FinishedAt = now
		attemptRec.Error = jsonErr.Error()
		rec.FinishedAt = &now
		rec.Status = StatusIncomplete
		rec.Reason = fmt.Sprintf("final output invalid JSON: %s", jsonErr.Error())
		rec.Items = []ItemRecord{{
			Key:      f.Name,
			Scope:    f.Name,
			Status:   ItemExcluded,
			Input:    bytes.Clone(stageInput),
			Attempts: []AttemptRecord{attemptRec},
			Reason:   rec.Reason,
			Error:    jsonErr.Error(),
		}}
		if emitErr := rc.emit(ctx, Event{
			Type:      EventFinalizeChecked,
			Stage:     f.Name,
			StageKind: StageFinalize,
			Status:    StatusIncomplete,
			Reason:    rec.Reason,
			Error:     jsonErr.Error(),
			Usage:     &rec.Usage,
		}); emitErr != nil {
			return rec, emitErr
		}
		return rec, nil
	}

	viol, vErr := f.Validate(ctx, bytes.Clone(stageInput), bytes.Clone(resp.Output), cloneImages(resp.Images))

	now := time.Now().UTC()
	attemptRec.FinishedAt = now
	rec.FinishedAt = &now

	if vErr != nil {
		attemptRec.Error = vErr.Error()
		rec.Items = []ItemRecord{{
			Key:      f.Name,
			Scope:    f.Name,
			Status:   ItemExcluded,
			Input:    bytes.Clone(stageInput),
			Attempts: []AttemptRecord{attemptRec},
			Error:    vErr.Error(),
		}}
		if IsFatal(vErr) || ctx.Err() != nil {
			rec.Status = StatusError
			rec.Error = vErr.Error()
			return rec, vErr
		}
		rec.Status = StatusIncomplete
		rec.Reason = fmt.Sprintf("final mechanical validation error: %s", vErr.Error())
		return rec, nil
	}

	if viol != nil {
		v := normalizeMechanicalViolation(viol)
		attemptRec.MechanicalViolation = cloneViolation(&v)
		rec.Status = StatusIncomplete
		rec.Reason = fmt.Sprintf("final mechanical validation failed at %s: %s", v.Location, v.ImpactOrRequirement)
		rec.Items = []ItemRecord{{
			Key:           f.Name,
			Scope:         f.Name,
			Status:        ItemExcluded,
			Input:         bytes.Clone(stageInput),
			Output:        bytes.Clone(resp.Output),
			Attempts:      []AttemptRecord{attemptRec},
			Reason:        rec.Reason,
			LastViolation: cloneViolation(&v),
		}}
		if emitErr := rc.emit(ctx, Event{
			Type:      EventFinalizeChecked,
			Stage:     f.Name,
			StageKind: StageFinalize,
			Status:    StatusIncomplete,
			Output:    bytes.Clone(resp.Output),
			Violation: cloneViolation(&v),
			Reason:    rec.Reason,
			Usage:     &rec.Usage,
		}); emitErr != nil {
			return rec, emitErr
		}
		return rec, nil
	}

	rec.Status = StatusCompleted
	rec.Output = bytes.Clone(resp.Output)
	rec.Reason = "final polish passed mechanical validation"
	rec.Items = []ItemRecord{{
		Key:      f.Name,
		Scope:    f.Name,
		Status:   ItemAccepted,
		Input:    bytes.Clone(stageInput),
		Output:   bytes.Clone(resp.Output),
		Attempts: []AttemptRecord{attemptRec},
		Reason:   rec.Reason,
	}}
	if emitErr := rc.emit(ctx, Event{
		Type:      EventFinalizeChecked,
		Stage:     f.Name,
		StageKind: StageFinalize,
		Status:    StatusCompleted,
		Output:    bytes.Clone(resp.Output),
		Reason:    rec.Reason,
		Usage:     &rec.Usage,
	}); emitErr != nil {
		return rec, emitErr
	}
	return rec, nil
}

// ExploreBuilder registers the sub-stages executed during each round of an Explore stage.
// Only Step and Action stages are permitted (no nested Explore or Finalize).
type ExploreBuilder struct {
	owner      *Ordo
	prefix     string
	stages     []registeredStage
	stageNames map[string]struct{}
}

// AddStep registers a Step executed inside each exploration round.
func (b *ExploreBuilder) AddStep(step Step) error {
	normalized, err := b.owner.validateStep(step)
	if err != nil {
		return err
	}
	if _, exists := b.stageNames[normalized.Name]; exists {
		return fmt.Errorf("%w: duplicate explore sub-stage name %q in %q", ErrInvalidConfig, normalized.Name, b.prefix)
	}
	if normalized.AttemptScope == normalized.Name {
		normalized.AttemptScope = b.prefix + "/" + normalized.Name
	}
	b.stageNames[normalized.Name] = struct{}{}
	b.stages = append(b.stages, registeredStage{
		name: normalized.Name,
		kind: StageStep,
		step: &normalized,
	})
	return nil
}

// AddAction registers a deterministic Action executed inside each exploration round.
func (b *ExploreBuilder) AddAction(name string, fn ActionFunc) error {
	if strings.TrimSpace(name) == "" {
		return fmt.Errorf("%w: explore sub-action name is required", ErrInvalidConfig)
	}
	if fn == nil {
		return fmt.Errorf("%w: explore sub-action %q requires a non-nil function", ErrInvalidConfig, name)
	}
	if _, exists := b.stageNames[name]; exists {
		return fmt.Errorf("%w: duplicate explore sub-stage name %q in %q", ErrInvalidConfig, name, b.prefix)
	}
	b.stageNames[name] = struct{}{}
	b.stages = append(b.stages, registeredStage{
		name:   name,
		kind:   StageAction,
		action: fn,
	})
	return nil
}

type compiledExplore struct {
	spec      Explore
	subStages []registeredStage
}

func (o *Ordo) validateExplore(exp Explore) (*compiledExplore, error) {
	if strings.TrimSpace(exp.Name) == "" {
		return nil, fmt.Errorf("%w: explore name is required", ErrInvalidConfig)
	}
	if strings.TrimSpace(exp.Goal) == "" {
		return nil, fmt.Errorf("%w: explore %q requires Goal", ErrInvalidConfig, exp.Name)
	}
	if exp.Build == nil {
		return nil, fmt.Errorf("%w: explore %q requires Build", ErrInvalidConfig, exp.Name)
	}
	if exp.MaxRounds < 0 {
		return nil, fmt.Errorf("%w: explore %q MaxRounds must be >= 0", ErrInvalidConfig, exp.Name)
	}
	if exp.MaxRounds == 0 {
		exp.MaxRounds = o.cfg.defaultExploreMaxRounds
	}

	cov := exp.Coverage
	if cov.Connector == nil {
		cov.Connector = o.cfg.defaultReviewConnector
	}
	if cov.Connector == nil {
		return nil, fmt.Errorf("%w: explore %q Coverage requires Connector (or WithDefaultReviewConnector)", ErrInvalidConfig, exp.Name)
	}
	if strings.TrimSpace(cov.Criteria) == "" {
		return nil, fmt.Errorf("%w: explore %q Coverage requires Criteria", ErrInvalidConfig, exp.Name)
	}
	if !cov.Thinking.isValid() {
		return nil, fmt.Errorf("%w: explore %q Coverage has invalid thinking level %q", ErrInvalidConfig, exp.Name, cov.Thinking)
	}
	if cov.Thinking == ThinkingDefault {
		cov.Thinking = o.cfg.reviewThinking
	}
	if cov.CallTimeout < 0 {
		return nil, fmt.Errorf("%w: explore %q Coverage CallTimeout must be >= 0", ErrInvalidConfig, exp.Name)
	}
	if cov.CallTimeout == 0 {
		cov.CallTimeout = o.cfg.callTimeout
	}
	if len(cov.StageContext) > 0 {
		if err := validateJSON("explore "+exp.Name+" coverage stage_context", cov.StageContext); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
		}
	}
	cov.StageContext = bytes.Clone(cov.StageContext)
	exp.Coverage = cov

	builder := &ExploreBuilder{
		owner:      o,
		prefix:     exp.Name,
		stageNames: make(map[string]struct{}),
	}
	if err := exp.Build(builder); err != nil {
		return nil, err
	}
	if len(builder.stages) == 0 {
		return nil, fmt.Errorf("%w: explore %q must register at least one sub-stage", ErrInvalidConfig, exp.Name)
	}

	return &compiledExplore{
		spec:      exp,
		subStages: builder.stages,
	}, nil
}

func executeExplore(
	ctx context.Context,
	rc *runContext,
	ce *compiledExplore,
	input json.RawMessage,
) (stepExecution, error) {
	exp := ce.spec
	started := time.Now().UTC()
	rec := StageRecord{
		Name:      exp.Name,
		Kind:      StageExplore,
		Goal:      exp.Goal,
		StartedAt: started,
		Input:     bytes.Clone(input),
	}

	if err := rc.emit(ctx, Event{
		Type:      EventStageStarted,
		Stage:     exp.Name,
		StageKind: StageExplore,
		Input:     bytes.Clone(input),
	}); err != nil {
		return stepExecution{}, err
	}

	stageInput := input
	if exp.SelectInput != nil {
		selected, err := exp.SelectInput(ctx, bytes.Clone(input))
		if err != nil {
			now := time.Now().UTC()
			rec.FinishedAt = &now
			rec.Status = StatusError
			rec.Error = err.Error()
			return stepExecution{record: rec}, err
		}
		if err := validateJSON("explore "+exp.Name+" selected input", selected); err != nil {
			now := time.Now().UTC()
			rec.FinishedAt = &now
			rec.Status = StatusError
			rec.Error = err.Error()
			return stepExecution{record: rec}, err
		}
		stageInput = selected
		rec.Input = bytes.Clone(stageInput)
	}

	initialTasks, isArray, err := splitItems(stageInput)
	if err != nil {
		now := time.Now().UTC()
		rec.FinishedAt = &now
		rec.Status = StatusError
		rec.Error = err.Error()
		return stepExecution{record: rec}, err
	}
	if !isArray {
		err := fmt.Errorf("%w: explore stage %q requires a JSON array of Items", ErrInvalidItem, exp.Name)
		now := time.Now().UTC()
		rec.FinishedAt = &now
		rec.Status = StatusError
		rec.Error = err.Error()
		return stepExecution{record: rec}, err
	}
	if len(initialTasks) == 0 {
		now := time.Now().UTC()
		rec.FinishedAt = &now
		rec.Status = StatusEmpty
		rec.Output = json.RawMessage("[]")
		rec.Reason = "empty explore input"
		if err := rc.emit(ctx, Event{
			Type:      EventStageCompleted,
			Stage:     exp.Name,
			StageKind: StageExplore,
			Status:    StatusEmpty,
			Output:    rec.Output,
			Reason:    rec.Reason,
		}); err != nil {
			return stepExecution{}, err
		}
		return stepExecution{record: rec, accepted: []Item{}, isArray: true}, nil
	}

	covSysPrompt := buildSystemPrompt(RoleCoverage, exp.Goal, exp.Coverage.Criteria, rc.sharedCtx, exp.Coverage.StageContext, false)
	covSchema := coverageOutputSchema()

	var (
		acceptedOrder []string
		acceptedMap   = make(map[string]Item)
		allDeclined   []ItemRecord
		allExcluded   []ItemRecord
		allItems      []ItemRecord
		allImages     = make(map[string][]Image)
		exploredSet   = make(map[string]struct{})
		exploredOrder []string
		currentTasks  = initialTasks
	)

	recordExplored := func(tasks []Item) {
		for _, t := range tasks {
			if _, ok := exploredSet[t.Key]; !ok {
				exploredSet[t.Key] = struct{}{}
				exploredOrder = append(exploredOrder, t.Key)
			}
		}
	}
	mergeAccepted := func(items []Item, imgs map[string][]Image) {
		for _, it := range items {
			if _, exists := acceptedMap[it.Key]; !exists {
				acceptedOrder = append(acceptedOrder, it.Key)
			}
			acceptedMap[it.Key] = Item{Key: it.Key, Payload: bytes.Clone(it.Payload)}
		}
		for k, v := range imgs {
			allImages[k] = cloneImages(v)
		}
	}
	currentAcceptedList := func() []Item {
		out := make([]Item, 0, len(acceptedOrder))
		for _, k := range acceptedOrder {
			out = append(out, acceptedMap[k])
		}
		return out
	}

	for round := 1; round <= exp.MaxRounds; round++ {
		if err := ctx.Err(); err != nil {
			return stepExecution{record: rec}, err
		}

		recordExplored(currentTasks)
		dispatchedKeys := make([]string, len(currentTasks))
		for i, t := range currentTasks {
			dispatchedKeys[i] = t.Key
		}

		roundRec := ExploreRound{
			Round:          round,
			DispatchedKeys: dispatchedKeys,
		}

		curPayload, err := json.Marshal(currentTasks)
		if err != nil {
			return stepExecution{record: rec}, err
		}

		var (
			roundAccepted []Item
			roundDeclined []ItemRecord
			roundExcluded []ItemRecord
			roundImages   map[string][]Image
		)

	subLoop:
		for _, sub := range ce.subStages {
			switch sub.kind {
			case StageAction:
				actStarted := time.Now().UTC()
				actRes, actErr := sub.action(ctx, bytes.Clone(curPayload))
				actNow := time.Now().UTC()
				subRec := StageRecord{
					Name:       sub.name,
					Kind:       StageAction,
					StartedAt:  actStarted,
					FinishedAt: &actNow,
					Input:      bytes.Clone(curPayload),
				}
				if actErr != nil {
					subRec.Status = StatusError
					subRec.Error = actErr.Error()
					roundRec.SubStages = append(roundRec.SubStages, subRec)
					if IsFatal(actErr) || ctx.Err() != nil {
						rec.Rounds = append(rec.Rounds, roundRec)
						rec.Status = StatusError
						rec.Error = actErr.Error()
						return stepExecution{record: rec}, actErr
					}
					curPayload = json.RawMessage("[]")
					break subLoop
				}
				if len(actRes.Output) == 0 {
					actRes.Output = json.RawMessage("[]")
				}
				if err := validateJSON("explore action "+sub.name+" output", actRes.Output); err != nil {
					return stepExecution{record: rec}, err
				}
				subRec.Status = StatusCompleted
				subRec.Output = bytes.Clone(actRes.Output)
				roundRec.SubStages = append(roundRec.SubStages, subRec)
				curPayload = actRes.Output

			case StageStep:
				exec, stepErr := executeStep(ctx, rc, sub.step, curPayload, round, true)
				roundRec.SubStages = append(roundRec.SubStages, exec.record)
				rec.Usage.Add(exec.record.Usage)
				if stepErr != nil {
					rec.Rounds = append(rec.Rounds, roundRec)
					rec.Status = StatusError
					rec.Error = stepErr.Error()
					return stepExecution{record: rec}, stepErr
				}
				allItems = append(allItems, exec.record.Items...)
				roundAccepted = exec.accepted
				roundDeclined = append(roundDeclined, exec.declined...)
				roundExcluded = append(roundExcluded, exec.excluded...)
				roundImages = exec.images
				curPayload = exec.record.Output
			}
		}

		if ce.subStages[len(ce.subStages)-1].kind == StageAction {
			if parsed, ok, pErr := splitItems(curPayload); pErr == nil && ok {
				roundAccepted = parsed
			}
		}

		mergeAccepted(roundAccepted, roundImages)
		allDeclined = append(allDeclined, roundDeclined...)
		allExcluded = append(allExcluded, roundExcluded...)

		roundRec.AcceptedCount = len(roundAccepted)
		roundRec.DeclinedCount = len(roundDeclined)
		roundRec.ExcludedCount = len(roundExcluded)

		if round >= exp.MaxRounds {
			rec.Rounds = append(rec.Rounds, roundRec)
			break
		}

		covVerdict, covUsage, covModel, covErr := evaluateCoverage(
			ctx,
			rc,
			exp,
			round,
			exploredOrder,
			exploredSet,
			currentAcceptedList(),
			covSysPrompt,
			covSchema,
		)
		roundRec.CoverageUsage = covUsage
		roundRec.CoverageModel = covModel
		rec.Usage.Add(covUsage)

		if covErr != nil {
			roundRec.CoverageError = covErr.Error()
			rec.Rounds = append(rec.Rounds, roundRec)
			if IsFatal(covErr) || ctx.Err() != nil {
				rec.Status = StatusError
				rec.Error = covErr.Error()
				return stepExecution{record: rec}, covErr
			}
			break
		}

		roundRec.Coverage = &covVerdict
		rec.Rounds = append(rec.Rounds, roundRec)

		if emitErr := rc.emit(ctx, Event{
			Type:      EventCoverageEvaluated,
			Stage:     exp.Name,
			StageKind: StageExplore,
			Round:     round,
			Coverage:  &covVerdict,
			Reason:    covVerdict.Reason,
			Usage:     &covUsage,
		}); emitErr != nil {
			return stepExecution{}, emitErr
		}

		if covVerdict.Sufficient || len(covVerdict.Gaps) == 0 {
			break
		}

		nextTasks := make([]Item, len(covVerdict.Gaps))
		for i, g := range covVerdict.Gaps {
			nextTasks[i] = g.Task
		}
		if emitErr := rc.emit(ctx, Event{
			Type:      EventExploreSupplement,
			Stage:     exp.Name,
			StageKind: StageExplore,
			Round:     round + 1,
			Reason:    covVerdict.Reason,
		}); emitErr != nil {
			return stepExecution{}, emitErr
		}
		currentTasks = nextTasks
	}

	accumulated := currentAcceptedList()
	rec.Items = allItems

	check := exp.Satisfied
	if check == nil {
		check = RequireAtLeast(1)
	}
	ok, reason, checkErr := check(ctx, StageResult{
		Accepted: accumulated,
		Declined: allDeclined,
		Excluded: allExcluded,
		Images:   cloneImageMap(allImages),
	})
	now := time.Now().UTC()
	rec.FinishedAt = &now

	if checkErr != nil {
		rec.Status = StatusError
		rec.Error = checkErr.Error()
		return stepExecution{record: rec, isArray: true}, checkErr
	}
	if strings.TrimSpace(reason) == "" {
		if ok {
			reason = "explore stage satisfied"
		} else {
			reason = "explore stage unsatisfied"
		}
	}
	rec.Reason = reason

	if !ok {
		rec.Status = StatusIncomplete
		if emitErr := rc.emit(ctx, Event{
			Type:      EventStageIncomplete,
			Stage:     exp.Name,
			StageKind: StageExplore,
			Status:    StatusIncomplete,
			Reason:    reason,
			Usage:     &rec.Usage,
		}); emitErr != nil {
			return stepExecution{}, emitErr
		}
		return stepExecution{
			record:   rec,
			accepted: accumulated,
			declined: allDeclined,
			excluded: allExcluded,
			images:   allImages,
			isArray:  true,
		}, nil
	}

	outBytes, err := json.Marshal(accumulated)
	if err != nil {
		rec.Status = StatusError
		rec.Error = err.Error()
		return stepExecution{record: rec, isArray: true}, err
	}
	rec.Status = StatusCompleted
	rec.Output = outBytes

	if emitErr := rc.emit(ctx, Event{
		Type:      EventStageCompleted,
		Stage:     exp.Name,
		StageKind: StageExplore,
		Status:    StatusCompleted,
		Output:    bytes.Clone(outBytes),
		Reason:    reason,
		Usage:     &rec.Usage,
	}); emitErr != nil {
		return stepExecution{}, emitErr
	}

	return stepExecution{
		record:   rec,
		accepted: accumulated,
		declined: allDeclined,
		excluded: allExcluded,
		images:   allImages,
		isArray:  true,
	}, nil
}

func evaluateCoverage(
	ctx context.Context,
	rc *runContext,
	exp Explore,
	round int,
	exploredOrder []string,
	exploredSet map[string]struct{},
	accepted []Item,
	covSysPrompt string,
	covSchema json.RawMessage,
) (CoverageVerdict, TokenUsage, string, error) {
	var (
		totalUsage TokenUsage
		lastModel  string
		lastErr    error
		corr       *correctionPayload
	)

	baseInput, err := buildCoverageInput(round, exploredOrder, accepted)
	if err != nil {
		return CoverageVerdict{}, totalUsage, "", Fatal(err)
	}

	for attempt := 1; attempt <= rc.cfg.maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return CoverageVerdict{}, totalUsage, lastModel, err
		}

		reqInput := baseInput
		if corr != nil {
			wrapped, mErr := json.Marshal(map[string]any{
				"coverage_input": json.RawMessage(baseInput),
				"correction":     corr,
			})
			if mErr != nil {
				return CoverageVerdict{}, totalUsage, lastModel, Fatal(mErr)
			}
			reqInput = wrapped
		}

		covCtx, cancel := context.WithTimeout(ctx, exp.Coverage.CallTimeout)
		resp, callErr := exp.Coverage.Connector.Call(covCtx, ModelRequest{
			Role:         RoleCoverage,
			Stage:        exp.Name,
			TargetKey:    fmt.Sprintf("coverage-round-%d", round),
			Attempt:      attempt,
			SystemPrompt: covSysPrompt,
			Input:        reqInput,
			OutputSchema: bytes.Clone(covSchema),
			Thinking:     exp.Coverage.Thinking,
		})
		cancel()

		if callErr != nil {
			if IsFatal(callErr) || ctx.Err() != nil {
				return CoverageVerdict{}, totalUsage, lastModel, callErr
			}
			lastErr = callErr
			corr = nil
			continue
		}

		totalUsage.Add(resp.Usage)
		lastModel = resp.ModelName

		verdict, decErr := decodeCoverageVerdict(resp.Output)
		if decErr != nil {
			lastErr = decErr
			corr = &correctionPayload{
				Attempt:             attempt + 1,
				Kind:                ViolationMechanical,
				Location:            "coverage_verdict",
				ImpactOrRequirement: decErr.Error(),
			}
			continue
		}

		if dupErr := checkCoverageScopes(verdict.Gaps, exploredSet, exp.AllowRevisit); dupErr != nil {
			lastErr = dupErr
			corr = &correctionPayload{
				Attempt:             attempt + 1,
				Kind:                ViolationMechanical,
				Location:            "gaps.task.key",
				ImpactOrRequirement: dupErr.Error(),
				PreviousOutput:      bytes.Clone(resp.Output),
			}
			continue
		}

		return verdict, totalUsage, lastModel, nil
	}

	if lastErr == nil {
		lastErr = fmt.Errorf("%w: coverage evaluation exhausted %d attempts", ErrInvalidGap, rc.cfg.maxAttempts)
	}
	return CoverageVerdict{}, totalUsage, lastModel, lastErr
}

func checkCoverageScopes(gaps []CoverageGap, explored map[string]struct{}, allowRevisit bool) error {
	seenInBatch := make(map[string]struct{}, len(gaps))
	for _, g := range gaps {
		k := strings.TrimSpace(g.Task.Key)
		if _, dup := seenInBatch[k]; dup {
			return fmt.Errorf("%w: duplicate key %q within supplementary gaps", ErrDuplicateScope, k)
		}
		seenInBatch[k] = struct{}{}
		if !allowRevisit {
			if _, prior := explored[k]; prior {
				return fmt.Errorf("%w: scope key %q was already explored", ErrDuplicateScope, k)
			}
		}
	}
	return nil
}
