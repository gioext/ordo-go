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
	name     string
	kind     StageKind
	action   ActionFunc
	step     *Step
	explore  *compiledExplore
	finalize *Finalize
}

type compiledExplore struct {
	spec           Explore
	coverageSchema json.RawMessage
}

type runContext struct {
	cfg       config
	sharedCtx json.RawMessage
	tracker   *runTracker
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
		tracker:   tracker,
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
		case StageAction:
			started := time.Now().UTC()
			stageIn := view.LastOutput()
			res, err := st.action(runCtx, view)
			now := time.Now().UTC()
			log := StageLog{
				Name:       st.name,
				Kind:       StageAction,
				StartedAt:  started,
				FinishedAt: &now,
				Input:      stageIn,
			}
			if err != nil {
				log.Status = StatusError
				log.Error = err.Error()
				tracker.recordStage(log, nil, false)
				return tracker.finish(StatusError, view.LastOutput(), fmt.Sprintf("action %q failed", st.name), err.Error()), err
			}

			out := res.Output
			if len(out) == 0 {
				out = stageIn
			}
			if err := validateJSON("action "+st.name+" output", out); err != nil {
				log.Status = StatusError
				log.Error = err.Error()
				tracker.recordStage(log, nil, false)
				return tracker.finish(StatusError, view.LastOutput(), "invalid action output JSON", err.Error()), err
			}

			status := StatusCompleted
			if res.Done && res.Status != "" {
				status = res.Status
			}
			reason := strings.TrimSpace(res.Reason)
			if reason == "" {
				reason = "action completed"
			}
			log.Status = status
			log.Output = bytes.Clone(out)
			log.Reason = reason
			tracker.recordStage(log, nil, false)
			lastReason = reason

			if res.Done {
				if status == StatusIncomplete || status == StatusEmpty {
					return tracker.finish(status, out, reason, ""), nil
				}
				return tracker.finish(StatusCompleted, out, reason, ""), nil
			}

		case StageStep:
			res, err := executeStep(runCtx, rc, st.step, view)
			tracker.recordStage(res.log, res.accepted, false)
			if err != nil {
				return tracker.finish(StatusError, view.LastOutput(), fmt.Sprintf("step %q failed", st.name), err.Error()), err
			}
			lastReason = res.log.Reason
			if res.log.Status == StatusEmpty || res.log.Status == StatusIncomplete {
				return tracker.finish(res.log.Status, res.log.Output, res.log.Reason, ""), nil
			}

		case StageExplore:
			res, err := executeExplore(runCtx, rc, st.explore, view)
			tracker.recordStage(res.log, res.accepted, res.degraded)
			if err != nil {
				return tracker.finish(StatusError, view.LastOutput(), fmt.Sprintf("explore %q failed", st.name), err.Error()), err
			}
			lastReason = res.log.Reason
			if res.log.Status == StatusEmpty || res.log.Status == StatusIncomplete {
				return tracker.finish(res.log.Status, res.log.Output, res.log.Reason, ""), nil
			}

		case StageFinalize:
			log, err := executeFinalize(runCtx, rc, st.finalize, view)
			tracker.recordStage(log, nil, false)
			if err != nil {
				return tracker.finish(StatusError, view.LastOutput(), fmt.Sprintf("finalize %q failed", st.name), err.Error()), err
			}
			lastReason = log.Reason
			if log.Status == StatusIncomplete {
				return tracker.finish(StatusIncomplete, log.Output, log.Reason, ""), nil
			}
		}
	}

	return tracker.finish(StatusCompleted, view.LastOutput(), lastReason, ""), nil
}

func resolveStageInput(ctx context.Context, stageName string, fn InputFunc, view *RunView) (json.RawMessage, error) {
	if fn == nil {
		return view.LastOutput(), nil
	}
	selected, err := fn(ctx, view)
	if err != nil {
		return nil, err
	}
	if err := validateJSON("stage "+stageName+" input", selected); err != nil {
		return nil, err
	}
	return selected, nil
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
	seen := make(map[string]struct{}, len(items))
	for i := range items {
		if err := validateItem(fmt.Sprintf("item[%d]", i), items[i]); err != nil {
			return nil, false, err
		}
		key := strings.TrimSpace(items[i].Key)
		if _, dup := seen[key]; dup {
			return nil, false, fmt.Errorf("%w: duplicate item key %q", ErrInvalidItem, key)
		}
		seen[key] = struct{}{}
		items[i].Key = key
	}
	return items, true, nil
}

type stepOutcome struct {
	log      StageLog
	accepted []Item
	degraded bool
}

type itemOutcome struct {
	key        string
	status     string // "accepted", "declined", "excluded"
	output     json.RawMessage
	executions []ExecutionLog
	usage      TokenUsage
}

func executeStep(ctx context.Context, rc *runContext, s *Step, view *RunView) (stepOutcome, error) {
	started := time.Now().UTC()
	log := StageLog{
		Name:      s.Name,
		Kind:      StageStep,
		Goal:      s.Goal,
		StartedAt: started,
	}

	stageInput, err := resolveStageInput(ctx, s.Name, s.Input, view)
	if err != nil {
		now := time.Now().UTC()
		log.FinishedAt = &now
		log.Status = StatusError
		log.Error = err.Error()
		return stepOutcome{log: log}, err
	}
	log.Input = bytes.Clone(stageInput)

	items, isArray, err := splitItems(stageInput)
	if err != nil {
		now := time.Now().UTC()
		log.FinishedAt = &now
		log.Status = StatusError
		log.Error = err.Error()
		return stepOutcome{log: log}, err
	}
	if isArray && len(items) == 0 {
		now := time.Now().UTC()
		log.FinishedAt = &now
		log.Status = StatusEmpty
		log.Output = json.RawMessage("[]")
		log.Reason = "empty item input"
		return stepOutcome{log: log, accepted: []Item{}}, nil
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

	outcomes, fatalErr := runStepItems(ctx, rc, s, items, 0, workerSysPrompt, reviewSysPrompt, reviewSchema)
	var (
		accepted     = make([]Item, 0, len(outcomes))
		acceptedKeys []string
		declinedKeys []string
		excludedKeys []string
	)
	for _, out := range outcomes {
		log.Executions = append(log.Executions, out.executions...)
		log.Usage.Add(out.usage)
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
		return stepOutcome{log: log}, fatalErr
	}

	return finishEvaluatedStage(ctx, log, accepted, declinedKeys, excludedKeys, isArray, s.Satisfied)
}

func finishEvaluatedStage(
	ctx context.Context,
	log StageLog,
	accepted []Item,
	declinedKeys, excludedKeys []string,
	isArray bool,
	satisfiedFn SatisfiedFunc,
) (stepOutcome, error) {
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
		return stepOutcome{log: log}, checkErr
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
		return stepOutcome{log: log, accepted: accepted}, nil
	}
	if len(accepted) == 0 {
		log.Status = StatusEmpty
		if isArray {
			log.Output = json.RawMessage("[]")
		} else {
			log.Output = json.RawMessage("null")
		}
		return stepOutcome{log: log, accepted: accepted}, nil
	}

	if isArray {
		outBytes, err := json.Marshal(accepted)
		if err != nil {
			log.Status = StatusError
			log.Error = err.Error()
			return stepOutcome{log: log}, err
		}
		log.Output = outBytes
	} else {
		log.Output = bytes.Clone(accepted[0].Payload)
	}
	log.Status = StatusCompleted
	return stepOutcome{log: log, accepted: accepted}, nil
}

func runStepItems(
	ctx context.Context,
	rc *runContext,
	s *Step,
	items []Item,
	round int,
	workerSysPrompt, reviewSysPrompt string,
	reviewSchema json.RawMessage,
) ([]itemOutcome, error) {
	outcomes := make([]itemOutcome, len(items))
	err := rc.pool.Run(ctx, len(items), func(workerCtx context.Context, idx int) error {
		out, fatalErr := runStepItem(workerCtx, rc, s, items[idx], round, workerSysPrompt, reviewSysPrompt, reviewSchema)
		outcomes[idx] = out
		return fatalErr
	})
	return outcomes, err
}

func runStepItem(
	ctx context.Context,
	rc *runContext,
	s *Step,
	item Item,
	round int,
	workerSysPrompt, reviewSysPrompt string,
	reviewSchema json.RawMessage,
) (itemOutcome, error) {
	out := itemOutcome{key: item.Key, status: "excluded"}
	var corr *correctionPayload

	for attempt := 1; attempt <= s.MaxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return out, err
		}

		workerInput, err := buildWorkerInput(item.Key, item.Payload, corr)
		if err != nil {
			return out, Fatal(fmt.Errorf("stage %q item %q build input: %w", s.Name, item.Key, err))
		}

		execLog := ExecutionLog{
			Round:     round,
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
			OutputSchema: bytes.Clone(s.OutputSchema),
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
			if IsFatal(callErr) || ctx.Err() != nil {
				return out, callErr
			}
			corr = nil
			continue
		}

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
				Attempt:             attempt + 1,
				Kind:                v.Kind,
				Location:            v.Location,
				ImpactOrRequirement: v.ImpactOrRequirement,
			}
			continue
		}

		if s.Validate != nil {
			viol, vErr := s.Validate(ctx, bytes.Clone(item.Payload), bytes.Clone(resp.Output))
			if vErr != nil {
				execLog.Error = vErr.Error()
				out.executions = append(out.executions, execLog)
				if IsFatal(vErr) || ctx.Err() != nil {
					return out, vErr
				}
				corr = nil
				continue
			}
			if viol != nil {
				v := normalizeMechanicalViolation(viol)
				execLog.Violation = &v
				out.executions = append(out.executions, execLog)
				corr = &correctionPayload{
					Attempt:             attempt + 1,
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

		verdict, revLogs, revUsage, revErr := runReview(ctx, rc, s, item, round, resp.Output, reviewSysPrompt, reviewSchema)
		out.executions = append(out.executions, revLogs...)
		out.usage.Add(revUsage)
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
				Attempt:             attempt + 1,
				Kind:                v.Kind,
				Location:            v.Location,
				ImpactOrRequirement: v.ImpactOrRequirement,
				PreviousOutput:      bytes.Clone(resp.Output),
			}
		}
	}

	return out, nil
}

// runReview retries transient review transport or verdict-format errors independently
// so a valid worker output is never discarded due to reviewer-side failures.
func runReview(
	ctx context.Context,
	rc *runContext,
	s *Step,
	item Item,
	round int,
	workerOutput json.RawMessage,
	reviewSysPrompt string,
	reviewSchema json.RawMessage,
) (Verdict, []ExecutionLog, TokenUsage, error) {
	var (
		logs       []ExecutionLog
		totalUsage TokenUsage
		corr       *correctionPayload
		lastErr    error
	)

	for attempt := 1; attempt <= rc.cfg.maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return Verdict{}, logs, totalUsage, err
		}

		revInput, err := buildReviewInput(item.Key, item.Payload, workerOutput, corr)
		if err != nil {
			return Verdict{}, logs, totalUsage, Fatal(fmt.Errorf("stage %q item %q build review input: %w", s.Name, item.Key, err))
		}

		execLog := ExecutionLog{
			Round:     round,
			Key:       item.Key,
			Attempt:   attempt,
			Role:      RoleReview,
			StartedAt: time.Now().UTC(),
			Input:     bytes.Clone(revInput),
		}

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
			if IsFatal(callErr) || ctx.Err() != nil {
				return Verdict{}, logs, totalUsage, callErr
			}
			lastErr = callErr
			corr = nil
			continue
		}

		execLog.Output = bytes.Clone(resp.Output)
		verdict, decErr := decodeVerdict(resp.Output, s.Review.AllowDecline)
		if decErr != nil {
			execLog.Error = decErr.Error()
			logs = append(logs, execLog)
			lastErr = decErr
			corr = &correctionPayload{
				Attempt:             attempt + 1,
				Kind:                ViolationMechanical,
				Location:            "verdict",
				ImpactOrRequirement: decErr.Error(),
			}
			continue
		}

		execLog.Verdict = &verdict
		logs = append(logs, execLog)
		return verdict, logs, totalUsage, nil
	}

	if lastErr == nil {
		lastErr = fmt.Errorf("%w: review exhausted %d attempts", ErrInvalidVerdict, rc.cfg.maxAttempts)
	}
	return Verdict{}, logs, totalUsage, lastErr
}

func executeExplore(ctx context.Context, rc *runContext, ce *compiledExplore, view *RunView) (stepOutcome, error) {
	exp := ce.spec
	started := time.Now().UTC()
	log := StageLog{
		Name:      exp.Name,
		Kind:      StageExplore,
		Goal:      exp.Step.Goal,
		StartedAt: started,
	}

	stageInput, err := resolveStageInput(ctx, exp.Name, exp.Step.Input, view)
	if err != nil {
		now := time.Now().UTC()
		log.FinishedAt = &now
		log.Status = StatusError
		log.Error = err.Error()
		return stepOutcome{log: log}, err
	}
	log.Input = bytes.Clone(stageInput)

	initialTasks, isArray, err := splitItems(stageInput)
	if err != nil {
		now := time.Now().UTC()
		log.FinishedAt = &now
		log.Status = StatusError
		log.Error = err.Error()
		return stepOutcome{log: log}, err
	}
	if !isArray {
		err := fmt.Errorf("%w: explore stage %q requires a JSON array of Items", ErrInvalidItem, exp.Name)
		now := time.Now().UTC()
		log.FinishedAt = &now
		log.Status = StatusError
		log.Error = err.Error()
		return stepOutcome{log: log}, err
	}
	if len(initialTasks) == 0 {
		now := time.Now().UTC()
		log.FinishedAt = &now
		log.Status = StatusEmpty
		log.Output = json.RawMessage("[]")
		log.Reason = "empty explore input"
		return stepOutcome{log: log, accepted: []Item{}}, nil
	}

	workerSysPrompt := buildSystemPrompt(RoleWorker, exp.Step.Goal, exp.Step.Instruction, rc.sharedCtx, exp.Step.StageContext, false)
	var reviewSysPrompt string
	var reviewSchema json.RawMessage
	if exp.Step.Review != nil {
		reviewSysPrompt = buildSystemPrompt(RoleReview, exp.Step.Goal, exp.Step.Review.Criteria, rc.sharedCtx, exp.Step.StageContext, exp.Step.Review.AllowDecline)
		reviewSchema = verdictOutputSchema(exp.Step.Review.AllowDecline)
	}
	covSysPrompt := buildSystemPrompt(RoleCoverage, exp.Step.Goal, exp.Coverage.Criteria, rc.sharedCtx, exp.Coverage.StageContext, false)

	var (
		accepted       []Item
		acceptedKeys   []string
		declinedKeys   []string
		excludedKeys   []string
		exploredSet    = make(map[string]struct{})
		exploredOrder  []string
		currentTasks   = initialTasks
		coverageFailed bool
	)

	for round := 1; round <= exp.MaxRounds; round++ {
		if err := ctx.Err(); err != nil {
			now := time.Now().UTC()
			log.FinishedAt = &now
			log.Status = StatusError
			log.Error = err.Error()
			return stepOutcome{log: log}, err
		}

		for _, t := range currentTasks {
			k := strings.TrimSpace(t.Key)
			if _, seen := exploredSet[k]; !seen {
				exploredSet[k] = struct{}{}
				exploredOrder = append(exploredOrder, k)
			}
		}

		outcomes, fatalErr := runStepItems(ctx, rc, &exp.Step, currentTasks, round, workerSysPrompt, reviewSysPrompt, reviewSchema)
		for _, out := range outcomes {
			log.Executions = append(log.Executions, out.executions...)
			log.Usage.Add(out.usage)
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
		if fatalErr != nil {
			now := time.Now().UTC()
			log.FinishedAt = &now
			log.Status = StatusError
			log.Error = fatalErr.Error()
			log.AcceptedKeys = acceptedKeys
			log.DeclinedKeys = declinedKeys
			log.ExcludedKeys = excludedKeys
			return stepOutcome{log: log}, fatalErr
		}

		if round >= exp.MaxRounds {
			break
		}

		covVerdict, covLogs, covUsage, covErr := evaluateCoverage(
			ctx, rc, exp, round, exploredOrder, exploredSet, accepted, covSysPrompt, ce.coverageSchema,
		)
		log.Executions = append(log.Executions, covLogs...)
		log.Usage.Add(covUsage)

		if covErr != nil {
			if IsFatal(covErr) || ctx.Err() != nil {
				now := time.Now().UTC()
				log.FinishedAt = &now
				log.Status = StatusError
				log.Error = covErr.Error()
				log.AcceptedKeys = acceptedKeys
				log.DeclinedKeys = declinedKeys
				log.ExcludedKeys = excludedKeys
				return stepOutcome{log: log}, covErr
			}
			coverageFailed = true
			break
		}

		if covVerdict.Sufficient || len(covVerdict.Gaps) == 0 {
			break
		}

		nextTasks := make([]Item, len(covVerdict.Gaps))
		for i, g := range covVerdict.Gaps {
			nextTasks[i] = Item{Key: strings.TrimSpace(g.Task.Key), Payload: bytes.Clone(g.Task.Payload)}
		}
		currentTasks = nextTasks
	}

	if accepted == nil {
		accepted = []Item{}
	}
	log.AcceptedKeys = acceptedKeys
	log.DeclinedKeys = declinedKeys
	log.ExcludedKeys = excludedKeys

	res, err := finishEvaluatedStage(ctx, log, accepted, declinedKeys, excludedKeys, true, exp.Satisfied)
	if coverageFailed {
		res.degraded = true
		if res.log.Reason != "" {
			res.log.Reason += " (coverage evaluation degraded)"
		} else {
			res.log.Reason = "coverage evaluation degraded"
		}
	}
	return res, err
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
) (CoverageVerdict, []ExecutionLog, TokenUsage, error) {
	var (
		logs       []ExecutionLog
		totalUsage TokenUsage
		corr       *correctionPayload
		lastErr    error
	)

	for attempt := 1; attempt <= rc.cfg.maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return CoverageVerdict{}, logs, totalUsage, err
		}

		reqInput, err := buildCoverageInput(round, exploredOrder, accepted, corr)
		if err != nil {
			return CoverageVerdict{}, logs, totalUsage, Fatal(err)
		}

		execLog := ExecutionLog{
			Round:     round,
			Key:       fmt.Sprintf("coverage-round-%d", round),
			Attempt:   attempt,
			Role:      RoleCoverage,
			StartedAt: time.Now().UTC(),
			Input:     bytes.Clone(reqInput),
		}

		callCtx, cancel := context.WithTimeout(ctx, rc.cfg.callTimeout)
		resp, callErr := exp.Coverage.Connector.Call(callCtx, ModelRequest{
			Role:         RoleCoverage,
			Stage:        exp.Name,
			TargetKey:    execLog.Key,
			Attempt:      attempt,
			SystemPrompt: covSysPrompt,
			Input:        reqInput,
			OutputSchema: bytes.Clone(covSchema),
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
			if IsFatal(callErr) || ctx.Err() != nil {
				return CoverageVerdict{}, logs, totalUsage, callErr
			}
			lastErr = callErr
			corr = nil
			continue
		}

		execLog.Output = bytes.Clone(resp.Output)

		verdict, decErr := decodeCoverageVerdict(resp.Output)
		if decErr != nil {
			execLog.Error = decErr.Error()
			logs = append(logs, execLog)
			lastErr = decErr
			corr = &correctionPayload{
				Attempt:             attempt + 1,
				Kind:                ViolationMechanical,
				Location:            "coverage_verdict",
				ImpactOrRequirement: decErr.Error(),
			}
			continue
		}

		if dupErr := checkCoverageScopes(verdict.Gaps, exploredSet); dupErr != nil {
			execLog.Error = dupErr.Error()
			logs = append(logs, execLog)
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

		execLog.Coverage = &verdict
		logs = append(logs, execLog)
		return verdict, logs, totalUsage, nil
	}

	if lastErr == nil {
		lastErr = fmt.Errorf("%w: coverage evaluation exhausted %d attempts", ErrInvalidGap, rc.cfg.maxAttempts)
	}
	return CoverageVerdict{}, logs, totalUsage, lastErr
}

func checkCoverageScopes(gaps []CoverageGap, explored map[string]struct{}) error {
	seenInBatch := make(map[string]struct{}, len(gaps))
	for _, g := range gaps {
		k := strings.TrimSpace(g.Task.Key)
		if _, dup := seenInBatch[k]; dup {
			return fmt.Errorf("%w: duplicate key %q within supplementary gaps", ErrDuplicateScope, k)
		}
		seenInBatch[k] = struct{}{}
		if _, prior := explored[k]; prior {
			return fmt.Errorf("%w: scope key %q was already explored", ErrDuplicateScope, k)
		}
	}
	return nil
}

func executeFinalize(ctx context.Context, rc *runContext, f *Finalize, view *RunView) (StageLog, error) {
	started := time.Now().UTC()
	log := StageLog{
		Name:      f.Name,
		Kind:      StageFinalize,
		Goal:      f.Goal,
		StartedAt: started,
	}

	stageInput, err := resolveStageInput(ctx, f.Name, f.Input, view)
	if err != nil {
		now := time.Now().UTC()
		log.FinishedAt = &now
		log.Status = StatusError
		log.Error = err.Error()
		return log, err
	}
	log.Input = bytes.Clone(stageInput)

	sysPrompt := buildSystemPrompt(RoleFinalize, f.Goal, f.Instruction, rc.sharedCtx, f.StageContext, false)
	finInput, err := buildFinalizeInput(stageInput)
	if err != nil {
		now := time.Now().UTC()
		log.FinishedAt = &now
		log.Status = StatusError
		log.Error = err.Error()
		return log, err
	}

	execLog := ExecutionLog{
		Key:       f.Name,
		Attempt:   1,
		Role:      RoleFinalize,
		StartedAt: time.Now().UTC(),
		Input:     bytes.Clone(finInput),
	}

	callCtx, cancel := context.WithTimeout(ctx, rc.cfg.callTimeout)
	resp, callErr := f.Connector.Call(callCtx, ModelRequest{
		Role:         RoleFinalize,
		Stage:        f.Name,
		TargetKey:    f.Name,
		Attempt:      1,
		SystemPrompt: sysPrompt,
		Input:        finInput,
		OutputSchema: bytes.Clone(f.OutputSchema),
	})
	cancel()
	execLog.FinishedAt = time.Now().UTC()
	execLog.Model = resp.ModelName
	execLog.RequestID = resp.RequestID
	execLog.ElapsedMS = resp.ElapsedMS
	execLog.Usage = resp.Usage
	execLog.RawText = resp.RawText
	log.Usage.Add(resp.Usage)

	if callErr != nil {
		now := time.Now().UTC()
		log.FinishedAt = &now
		execLog.Error = callErr.Error()
		log.Executions = []ExecutionLog{execLog}
		if IsFatal(callErr) || ctx.Err() != nil {
			log.Status = StatusError
			log.Error = callErr.Error()
			return log, callErr
		}
		log.Status = StatusIncomplete
		log.Reason = fmt.Sprintf("final polish failed: %s", callErr.Error())
		return log, nil
	}

	execLog.Output = bytes.Clone(resp.Output)

	if jsonErr := validateJSON("finalize output", resp.Output); jsonErr != nil {
		now := time.Now().UTC()
		log.FinishedAt = &now
		execLog.Error = jsonErr.Error()
		log.Executions = []ExecutionLog{execLog}
		log.Status = StatusIncomplete
		log.Reason = fmt.Sprintf("final output invalid JSON: %s", jsonErr.Error())
		return log, nil
	}

	viol, vErr := f.Validate(ctx, bytes.Clone(stageInput), bytes.Clone(resp.Output))
	now := time.Now().UTC()
	log.FinishedAt = &now

	if vErr != nil {
		execLog.Error = vErr.Error()
		log.Executions = []ExecutionLog{execLog}
		if IsFatal(vErr) || ctx.Err() != nil {
			log.Status = StatusError
			log.Error = vErr.Error()
			return log, vErr
		}
		log.Status = StatusIncomplete
		log.Reason = fmt.Sprintf("final mechanical validation error: %s", vErr.Error())
		return log, nil
	}

	if viol != nil {
		v := normalizeMechanicalViolation(viol)
		execLog.Violation = &v
		log.Executions = []ExecutionLog{execLog}
		log.Status = StatusIncomplete
		log.Reason = fmt.Sprintf("final mechanical validation failed at %s: %s", v.Location, v.ImpactOrRequirement)
		return log, nil
	}

	log.Executions = []ExecutionLog{execLog}
	log.Status = StatusCompleted
	log.Output = bytes.Clone(resp.Output)
	log.Reason = "final polish passed mechanical validation"
	return log, nil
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
