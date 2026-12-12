package ordo

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"
)

type registeredStage struct {
	name  string
	kind  StageKind
	fn    RunFunc
	model *ModelStep
}

type runContext struct {
	cfg       config
	sharedCtx json.RawMessage
	pool      *sharedPool
}

type sharedPool struct {
	sem chan struct{}
}

func newSharedPool(parallelism int) *sharedPool {
	return &sharedPool{sem: make(chan struct{}, parallelism)}
}

func (p *sharedPool) Run(ctx context.Context, count int, fn func(ctx context.Context, index int) error) error {
	if count == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		wg       sync.WaitGroup
		errOnce  sync.Once
		fatalErr error
	)
	setFatal := func(err error) {
		errOnce.Do(func() {
			fatalErr = err
			cancel()
		})
	}

Loop:
	for i := range count {
		select {
		case <-runCtx.Done():
			setFatal(runCtx.Err())
			break Loop
		case p.sem <- struct{}{}:
			if err := runCtx.Err(); err != nil {
				<-p.sem
				setFatal(err)
				break Loop
			}
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				defer func() { <-p.sem }()
				if err := fn(runCtx, idx); err != nil {
					setFatal(err)
				}
			}(i)
		}
	}

	wg.Wait()
	return fatalErr
}

func (o *Ordo) executeRun(ctx context.Context, runID string, input json.RawMessage) (RunResult, error) {
	tracker := newRunTracker(runID, o.cfg.sharedContext, input)
	rc := &runContext{
		cfg:       o.cfg,
		sharedCtx: bytes.Clone(o.cfg.sharedContext),
		pool:      newSharedPool(o.cfg.parallelism),
	}
	runCtx := tracker.withContext(ctx)
	view := tracker.view()
	lastReason := "workflow completed"

	for _, st := range o.stages {
		if err := runCtx.Err(); err != nil {
			return tracker.finish(StatusError, view.LastOutput(), "context canceled", err.Error()), err
		}

		switch st.kind {
		case StageFunc:
			started := time.Now().UTC()
			stageIn := view.LastOutput()
			res, err := st.fn(runCtx, view)
			now := time.Now().UTC()
			log := StageLog{
				Name:       st.name,
				Kind:       StageFunc,
				StartedAt:  started,
				FinishedAt: &now,
				Input:      stageIn,
			}
			if err != nil {
				log.Status = StatusError
				log.Error = err.Error()
				tracker.recordStage(log, nil)
				return tracker.finish(StatusError, view.LastOutput(), fmt.Sprintf("func stage %q failed", st.name), err.Error()), err
			}

			out := res.Output
			if len(out) == 0 {
				out = stageIn
			}
			if err := validateJSON("func stage "+st.name+" output", out); err != nil {
				log.Status = StatusError
				log.Error = err.Error()
				tracker.recordStage(log, nil)
				return tracker.finish(StatusError, view.LastOutput(), "invalid func stage output JSON", err.Error()), err
			}

			status := StatusCompleted
			if res.Done {
				if res.Status != "" {
					switch res.Status {
					case StatusCompleted, StatusEmpty, StatusIncomplete:
						status = res.Status
					default:
						err := Fatal(fmt.Errorf("%w: func stage %q returned invalid done status %q", ErrInvalidConfig, st.name, res.Status))
						log.Status = StatusError
						log.Error = err.Error()
						tracker.recordStage(log, nil)
						return tracker.finish(StatusError, view.LastOutput(), fmt.Sprintf("func stage %q returned invalid status", st.name), err.Error()), err
					}
				}
			} else if res.Status != "" && res.Status != StatusCompleted {
				err := Fatal(fmt.Errorf("%w: func stage %q returned non-completed status %q without Done=true", ErrInvalidConfig, st.name, res.Status))
				log.Status = StatusError
				log.Error = err.Error()
				tracker.recordStage(log, nil)
				return tracker.finish(StatusError, view.LastOutput(), fmt.Sprintf("func stage %q returned invalid status", st.name), err.Error()), err
			}
			reason := strings.TrimSpace(res.Reason)
			if reason == "" {
				reason = "func stage completed"
			}
			log.Status = status
			log.Output = bytes.Clone(out)
			log.Reason = reason
			tracker.recordStage(log, nil)
			lastReason = reason

			if res.Done {
				return tracker.finish(status, out, reason, ""), nil
			}

		case StageModel:
			log, accepted, err := executeModelStep(runCtx, rc, st.model, view)
			tracker.recordStage(log, accepted)
			if err != nil {
				return tracker.finish(StatusError, view.LastOutput(), fmt.Sprintf("model step %q failed", st.name), err.Error()), err
			}
			lastReason = log.Reason
			if log.Status == StatusIncomplete {
				return tracker.finish(log.Status, log.Output, log.Reason, ""), nil
			}
		}
	}

	return tracker.finish(StatusCompleted, view.LastOutput(), lastReason, ""), nil
}

type itemOutcome struct {
	key               string
	status            string // "accepted", "declined", "excluded"
	output            json.RawMessage
	executions        []ExecutionLog
	usage             TokenUsage
	providerResponses int
	lastCallErr       error
	reviewAttempts    int
	reviewResponses   int
	lastReviewCallErr error
}

func executeModelStep(ctx context.Context, rc *runContext, s *ModelStep, view *RunView) (StageLog, []Item, error) {
	started := time.Now().UTC()
	log := StageLog{
		Name:      s.Name,
		Kind:      StageModel,
		Goal:      s.Goal,
		StartedAt: started,
	}

	var (
		items      []Item
		isParallel = s.Tasks != nil
	)

	if isParallel {
		rawItems, err := s.Tasks(ctx, view)
		if err != nil {
			now := time.Now().UTC()
			log.FinishedAt = &now
			log.Status = StatusError
			log.Error = err.Error()
			return log, nil, err
		}
		valid, err := validateItems(rawItems)
		if err != nil {
			now := time.Now().UTC()
			log.FinishedAt = &now
			log.Status = StatusError
			log.Error = err.Error()
			return log, nil, err
		}
		inBytes, err := json.Marshal(valid)
		if err != nil {
			now := time.Now().UTC()
			log.FinishedAt = &now
			log.Status = StatusError
			log.Error = err.Error()
			return log, nil, err
		}
		log.Input = inBytes
		if len(valid) == 0 {
			now := time.Now().UTC()
			log.FinishedAt = &now
			log.Status = StatusEmpty
			log.Output = json.RawMessage("[]")
			log.Reason = "empty task queue"
			return log, []Item{}, nil
		}
		items = valid
	} else {
		stageInput := view.LastOutput()
		if s.Input != nil {
			selected, err := s.Input(ctx, view)
			if err != nil {
				now := time.Now().UTC()
				log.FinishedAt = &now
				log.Status = StatusError
				log.Error = err.Error()
				return log, nil, err
			}
			if err := validateJSON("step "+s.Name+" input", selected); err != nil {
				now := time.Now().UTC()
				log.FinishedAt = &now
				log.Status = StatusError
				log.Error = err.Error()
				return log, nil, err
			}
			stageInput = selected
		}
		log.Input = bytes.Clone(stageInput)
		items = []Item{{Key: s.Name, Payload: bytes.Clone(stageInput)}}
	}

	itemSchemas := make([]json.RawMessage, len(items))
	itemValidators := make([]*compiledSchema, len(items))
	for i, it := range items {
		if len(it.OutputSchema) > 0 {
			v, err := compileSchema(fmt.Sprintf("model step %s item %q output_schema", s.Name, it.Key), it.OutputSchema)
			if err != nil {
				now := time.Now().UTC()
				log.FinishedAt = &now
				log.Status = StatusError
				log.Error = err.Error()
				return log, nil, err
			}
			itemSchemas[i] = bytes.Clone(it.OutputSchema)
			itemValidators[i] = v
		} else if s.outputValidator != nil {
			itemSchemas[i] = bytes.Clone(s.OutputSchema)
			itemValidators[i] = s.outputValidator
		} else {
			err := fmt.Errorf("%w: model step %q item %q requires OutputSchema (on ModelStep or Item)", ErrInvalidConfig, s.Name, it.Key)
			now := time.Now().UTC()
			log.FinishedAt = &now
			log.Status = StatusError
			log.Error = err.Error()
			return log, nil, err
		}
	}

	workerSysPrompt := buildSystemPrompt(RoleWorker, s.Goal, s.Instruction, rc.sharedCtx, s.StageContext, false)
	var reviewSysPrompt string
	var reviewSchema json.RawMessage
	if s.Review != nil {
		reviewSysPrompt = buildSystemPrompt(RoleReview, s.Goal, s.Review.Criteria, rc.sharedCtx, s.StageContext, s.Review.AllowDecline)
		reviewSchema = verdictOutputSchema(s.Review.AllowDecline)
	}

	outcomes := make([]itemOutcome, len(items))
	fatalErr := rc.pool.Run(ctx, len(items), func(workerCtx context.Context, idx int) error {
		out, err := runModelItem(workerCtx, rc, s, items[idx], itemSchemas[idx], itemValidators[idx], workerSysPrompt, reviewSysPrompt, reviewSchema)
		outcomes[idx] = out
		return err
	})

	var (
		accepted          = make([]Item, 0, len(outcomes))
		acceptedKeys      []string
		declinedKeys      []string
		excludedKeys      []string
		providerResponses int
		lastCallErr       error
		reviewAttempts    int
		reviewResponses   int
		lastReviewCallErr error
	)
	for _, out := range outcomes {
		log.Executions = append(log.Executions, out.executions...)
		log.Usage.Add(out.usage)
		providerResponses += out.providerResponses
		if out.lastCallErr != nil {
			lastCallErr = out.lastCallErr
		}
		reviewAttempts += out.reviewAttempts
		reviewResponses += out.reviewResponses
		if out.lastReviewCallErr != nil {
			lastReviewCallErr = out.lastReviewCallErr
		}
		switch out.status {
		case "accepted":
			accepted = append(accepted, Item{Key: out.key, Payload: bytes.Clone(out.output)})
			acceptedKeys = append(acceptedKeys, out.key)
		case "declined":
			declinedKeys = append(declinedKeys, out.key)
		case "excluded":
			excludedKeys = append(excludedKeys, out.key)
		}
	}
	log.AcceptedKeys = acceptedKeys
	log.DeclinedKeys = declinedKeys
	log.ExcludedKeys = excludedKeys

	if fatalErr != nil {
		now := time.Now().UTC()
		log.FinishedAt = &now
		log.Status = StatusError
		log.Error = fatalErr.Error()
		return log, nil, fatalErr
	}

	if len(items) > 0 && providerResponses == 0 && lastCallErr != nil {
		err := Fatal(fmt.Errorf("model step %q: LLM provider unavailable across all %d item(s): %w", s.Name, len(items), lastCallErr))
		now := time.Now().UTC()
		log.FinishedAt = &now
		log.Status = StatusError
		log.Error = err.Error()
		return log, nil, err
	}
	if s.Review != nil && reviewAttempts > 0 && reviewResponses == 0 && lastReviewCallErr != nil {
		err := Fatal(fmt.Errorf("model step %q: review LLM provider unavailable across all %d review attempt(s): %w", s.Name, reviewAttempts, lastReviewCallErr))
		now := time.Now().UTC()
		log.FinishedAt = &now
		log.Status = StatusError
		log.Error = err.Error()
		return log, nil, err
	}

	satisfiedFn := s.Satisfied
	if satisfiedFn == nil {
		satisfiedFn = RequireAtLeast(1)
	}
	ok, reason, checkErr := satisfiedFn(ctx, StageResult{
		Accepted:     accepted,
		DeclinedKeys: declinedKeys,
		ExcludedKeys: excludedKeys,
	})
	now := time.Now().UTC()
	log.FinishedAt = &now

	if checkErr != nil {
		log.Status = StatusError
		log.Error = checkErr.Error()
		return log, nil, checkErr
	}
	if strings.TrimSpace(reason) == "" {
		if ok {
			reason = "stage completed"
		} else {
			reason = "stage goal unsatisfied"
		}
	}
	log.Reason = reason

	if !ok {
		log.Status = StatusIncomplete
		return log, accepted, nil
	}
	if len(accepted) == 0 {
		log.Status = StatusEmpty
		if isParallel {
			log.Output = json.RawMessage("[]")
		} else {
			log.Output = json.RawMessage("null")
		}
		return log, accepted, nil
	}

	if isParallel {
		outBytes, err := json.Marshal(accepted)
		if err != nil {
			log.Status = StatusError
			log.Error = err.Error()
			return log, nil, err
		}
		log.Output = outBytes
	} else {
		log.Output = bytes.Clone(accepted[0].Payload)
	}
	log.Status = StatusCompleted
	return log, accepted, nil
}

func runModelItem(
	ctx context.Context,
	rc *runContext,
	s *ModelStep,
	item Item,
	outputSchema json.RawMessage,
	outputValidator *compiledSchema,
	workerSysPrompt, reviewSysPrompt string,
	reviewSchema json.RawMessage,
) (itemOutcome, error) {
	out := itemOutcome{key: item.Key, status: "excluded"}
	var corr *correctionPayload

	for attempt := 1; attempt <= s.MaxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return out, err
		}

		if corr != nil {
			corr.Attempt = attempt
		}
		workerInput, err := buildWorkerInput(item.Key, item.Payload, corr)
		if err != nil {
			return out, Fatal(fmt.Errorf("stage %q item %q build input: %w", s.Name, item.Key, err))
		}

		execLog := ExecutionLog{
			Key:       item.Key,
			Attempt:   attempt,
			Role:      RoleWorker,
			StartedAt: time.Now().UTC(),
			Input:     bytes.Clone(workerInput),
		}

		callCtx, cancel := context.WithTimeout(ctx, rc.cfg.callTimeout)
		resp, callErr := s.Connector.Call(callCtx, ModelRequest{
			Role:         RoleWorker,
			Stage:        s.Name,
			TargetKey:    item.Key,
			Attempt:      attempt,
			SystemPrompt: workerSysPrompt,
			Input:        workerInput,
			OutputSchema: bytes.Clone(outputSchema),
			WebSearch:    s.WebSearch,
		})
		cancel()
		execLog.FinishedAt = time.Now().UTC()
		execLog.Model = resp.ModelName
		execLog.RequestID = resp.RequestID
		execLog.ElapsedMS = resp.ElapsedMS
		execLog.Usage = resp.Usage
		execLog.RawText = resp.RawText
		execLog.Citations = append([]string(nil), resp.Citations...)
		out.usage.Add(resp.Usage)

		if callErr != nil {
			execLog.Error = callErr.Error()
			out.executions = append(out.executions, execLog)
			out.lastCallErr = callErr
			if IsFatal(callErr) || ctx.Err() != nil {
				return out, callErr
			}
			continue
		}

		out.providerResponses++
		execLog.Output = bytes.Clone(resp.Output)

		if jsonErr := validateJSON("worker output", resp.Output); jsonErr != nil {
			v := Violation{
				Kind:                ViolationMechanical,
				Location:            "response",
				ImpactOrRequirement: "Output must be valid JSON matching the requested schema.",
			}
			execLog.Violation = &v
			execLog.Error = jsonErr.Error()
			out.executions = append(out.executions, execLog)
			corr = &correctionPayload{
				Kind:                v.Kind,
				Location:            v.Location,
				ImpactOrRequirement: v.ImpactOrRequirement,
			}
			continue
		}

		if outputValidator != nil {
			if viol := outputValidator.Validate(resp.Output); viol != nil {
				execLog.Violation = cloneViolation(viol)
				out.executions = append(out.executions, execLog)
				corr = &correctionPayload{
					Kind:                viol.Kind,
					Location:            viol.Location,
					ImpactOrRequirement: viol.ImpactOrRequirement,
					PreviousOutput:      bytes.Clone(resp.Output),
				}
				continue
			}
		}

		if s.Validate != nil {
			viol, vErr := s.Validate(ctx, ValidateInput{
				Input:     bytes.Clone(item.Payload),
				Output:    bytes.Clone(resp.Output),
				Citations: append([]string(nil), resp.Citations...),
			})
			if vErr != nil {
				execLog.Error = vErr.Error()
				out.executions = append(out.executions, execLog)
				if IsFatal(vErr) || ctx.Err() != nil {
					return out, vErr
				}
				continue
			}
			if viol != nil {
				if err := validateViolation(viol, true); err != nil {
					fatal := Fatal(fmt.Errorf("stage %q item %q validate returned invalid violation: %w", s.Name, item.Key, err))
					execLog.Error = fatal.Error()
					out.executions = append(out.executions, execLog)
					return out, fatal
				}
				v := *viol
				execLog.Violation = &v
				out.executions = append(out.executions, execLog)
				corr = &correctionPayload{
					Kind:                v.Kind,
					Location:            v.Location,
					ImpactOrRequirement: v.ImpactOrRequirement,
					PreviousOutput:      bytes.Clone(resp.Output),
				}
				continue
			}
		}

		out.executions = append(out.executions, execLog)

		if s.Review == nil {
			out.status = "accepted"
			out.output = bytes.Clone(resp.Output)
			return out, nil
		}

		verdict, revStats, revLogs, revUsage, revErr := runReview(ctx, rc, s, item, resp.Output, resp.Citations, reviewSysPrompt, reviewSchema)
		out.executions = append(out.executions, revLogs...)
		out.usage.Add(revUsage)
		out.reviewAttempts += revStats.attempts
		out.reviewResponses += revStats.providerResponses
		if revStats.lastCallErr != nil {
			out.lastReviewCallErr = revStats.lastCallErr
		}
		if revErr != nil {
			if IsFatal(revErr) || ctx.Err() != nil {
				return out, revErr
			}
			// Review exhausted its independent retry budget; exclude item without re-running the worker.
			return out, nil
		}

		switch verdict.Decision {
		case DecisionAccept:
			out.status = "accepted"
			out.output = bytes.Clone(resp.Output)
			return out, nil
		case DecisionDecline:
			out.status = "declined"
			out.output = bytes.Clone(resp.Output)
			return out, nil
		case DecisionRevise:
			v := *verdict.Violation
			corr = &correctionPayload{
				Kind:                v.Kind,
				Location:            v.Location,
				ImpactOrRequirement: v.ImpactOrRequirement,
				PreviousOutput:      bytes.Clone(resp.Output),
			}
		}
	}

	return out, nil
}

type reviewStats struct {
	attempts          int
	providerResponses int
	lastCallErr       error
}

// runReview retries transient review transport or verdict-format errors independently
// so a valid worker output is never discarded due to reviewer-side failures.
func runReview(
	ctx context.Context,
	rc *runContext,
	s *ModelStep,
	item Item,
	workerOutput json.RawMessage,
	citations []string,
	reviewSysPrompt string,
	reviewSchema json.RawMessage,
) (Verdict, reviewStats, []ExecutionLog, TokenUsage, error) {
	var (
		stats      reviewStats
		logs       []ExecutionLog
		totalUsage TokenUsage
		corr       *correctionPayload
		lastErr    error
	)

	for attempt := 1; attempt <= rc.cfg.maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return Verdict{}, stats, logs, totalUsage, err
		}

		if corr != nil {
			corr.Attempt = attempt
		}
		revInput, err := buildReviewInput(item.Key, item.Payload, workerOutput, citations, corr)
		if err != nil {
			return Verdict{}, stats, logs, totalUsage, Fatal(fmt.Errorf("stage %q item %q build review input: %w", s.Name, item.Key, err))
		}

		execLog := ExecutionLog{
			Key:       item.Key,
			Attempt:   attempt,
			Role:      RoleReview,
			StartedAt: time.Now().UTC(),
			Input:     bytes.Clone(revInput),
		}

		stats.attempts++
		callCtx, cancel := context.WithTimeout(ctx, rc.cfg.callTimeout)
		resp, callErr := s.Review.Connector.Call(callCtx, ModelRequest{
			Role:         RoleReview,
			Stage:        s.Name,
			TargetKey:    item.Key,
			Attempt:      attempt,
			SystemPrompt: reviewSysPrompt,
			Input:        revInput,
			OutputSchema: bytes.Clone(reviewSchema),
		})
		cancel()
		execLog.FinishedAt = time.Now().UTC()
		execLog.Model = resp.ModelName
		execLog.RequestID = resp.RequestID
		execLog.ElapsedMS = resp.ElapsedMS
		execLog.Usage = resp.Usage
		execLog.RawText = resp.RawText
		totalUsage.Add(resp.Usage)

		if callErr != nil {
			execLog.Error = callErr.Error()
			logs = append(logs, execLog)
			stats.lastCallErr = callErr
			if IsFatal(callErr) || ctx.Err() != nil {
				return Verdict{}, stats, logs, totalUsage, callErr
			}
			lastErr = callErr
			continue
		}

		stats.providerResponses++
		execLog.Output = bytes.Clone(resp.Output)
		verdict, decErr := decodeVerdict(resp.Output, s.Review.AllowDecline)
		if decErr != nil {
			execLog.Error = decErr.Error()
			logs = append(logs, execLog)
			lastErr = decErr
			corr = &correctionPayload{
				Kind:                ViolationMechanical,
				Location:            "verdict",
				ImpactOrRequirement: decErr.Error(),
			}
			continue
		}

		execLog.Verdict = &verdict
		logs = append(logs, execLog)
		return verdict, stats, logs, totalUsage, nil
	}

	if lastErr == nil {
		lastErr = fmt.Errorf("%w: review exhausted %d attempts", ErrInvalidVerdict, rc.cfg.maxAttempts)
	}
	return Verdict{}, stats, logs, totalUsage, lastErr
}
