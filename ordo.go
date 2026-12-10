package ordo

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

const (
	// DefaultParallelism is the default maximum number of concurrent workers across a run.
	DefaultParallelism = 16
	// DefaultMaxAttempts is the default maximum attempts per target (1 initial + 2 revisions).
	DefaultMaxAttempts = 3
	// DefaultExploreMaxRounds is the default total exploration rounds (1 initial + 1 supplementary).
	DefaultExploreMaxRounds = 2
	// DefaultCallTimeout is the default timeout for a single model invocation.
	DefaultCallTimeout = 300 * time.Second
)

type config struct {
	parallelism            int
	maxAttempts            int
	callTimeout            time.Duration
	defaultConnector       Connector
	defaultReviewConnector Connector
	sharedContext          json.RawMessage
}

// Option configures an Ordo workflow instance at initialization.
type Option func(*config)

// WithParallelism overrides DefaultParallelism (0 uses default).
func WithParallelism(n int) Option {
	return func(c *config) {
		c.parallelism = n
	}
}

// WithMaxAttempts overrides DefaultMaxAttempts (0 uses default).
func WithMaxAttempts(n int) Option {
	return func(c *config) {
		c.maxAttempts = n
	}
}

// WithCallTimeout overrides DefaultCallTimeout for each individual model call (0 uses default).
func WithCallTimeout(d time.Duration) Option {
	return func(c *config) {
		c.callTimeout = d
	}
}

// WithDefaultConnector sets the fallback execution Connector for Step and Finalize stages.
func WithDefaultConnector(conn Connector) Option {
	return func(c *config) {
		c.defaultConnector = conn
	}
}

// WithDefaultReviewConnector sets the fallback Connector for Review and Coverage stages.
func WithDefaultReviewConnector(conn Connector) Option {
	return func(c *config) {
		c.defaultReviewConnector = conn
	}
}

// WithContext sets an immutable JSON shared context placed in the cached system prompt prefix
// and exposed via RunView.SharedContext().
func WithContext(ctxJSON json.RawMessage) Option {
	return func(c *config) {
		c.sharedContext = bytes.Clone(ctxJSON)
	}
}

// Step defines a standard one-target-one-task stage supporting automatic single or parallel execution,
// mechanical-first validation, fatal-violation review, bounded revision, and per-item exclusion.
type Step struct {
	Name         string
	Goal         string
	Connector    Connector
	Instruction  string
	OutputSchema json.RawMessage
	StageContext json.RawMessage
	WebSearch    bool
	Input        InputFunc
	Validate     ValidateFunc
	Review       *Review
	Satisfied    SatisfiedFunc
	MaxAttempts  int
}

// Review configures the independent fatal-violation reviewer for a Step.
type Review struct {
	Connector    Connector
	Criteria     string
	AllowDecline bool
}

// Explore defines a bounded breadth-controlled exploration stage:
// run a single Step -> evaluate breadth once before integration -> run supplementary round(s) up to MaxRounds.
type Explore struct {
	Name      string
	Step      Step
	Coverage  Coverage
	MaxRounds int // Total exploration rounds including initial round (0 uses DefaultExploreMaxRounds = 2).
	Satisfied SatisfiedFunc
}

// Coverage configures the pre-integration breadth evaluator for an Explore stage.
type Coverage struct {
	Connector         Connector
	Criteria          string
	TaskPayloadSchema json.RawMessage // Required JSON Schema for supplementary gaps[].task.payload.
	StageContext      json.RawMessage
}

// Finalize defines the single-pass final polishing stage (1 polish pass -> 1 mechanical check only).
// LLM re-evaluation, retry loops, and downstream evaluated stages are structurally disallowed.
type Finalize struct {
	Name         string
	Goal         string
	Connector    Connector
	Instruction  string
	OutputSchema json.RawMessage
	StageContext json.RawMessage
	Input        InputFunc
	Validate     ValidateFunc
}

// Ordo orchestrates a predefined-plan, fixed-stage AI system workflow.
type Ordo struct {
	cfg          config
	stages       []registeredStage
	stageNames   map[string]struct{}
	hasFinalized bool
}

// New constructs and validates a new Ordo workflow orchestrator.
func New(opts ...Option) (*Ordo, error) {
	cfg := config{}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	if cfg.parallelism < 0 {
		return nil, fmt.Errorf("%w: parallelism must be >= 0", ErrInvalidConfig)
	}
	if cfg.maxAttempts < 0 {
		return nil, fmt.Errorf("%w: maxAttempts must be >= 0", ErrInvalidConfig)
	}
	if cfg.callTimeout < 0 {
		return nil, fmt.Errorf("%w: callTimeout must be >= 0", ErrInvalidConfig)
	}
	if len(cfg.sharedContext) > 0 {
		if err := validateJSON("shared context", cfg.sharedContext); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
		}
	}

	if cfg.parallelism == 0 {
		cfg.parallelism = DefaultParallelism
	}
	if cfg.maxAttempts == 0 {
		cfg.maxAttempts = DefaultMaxAttempts
	}
	if cfg.callTimeout == 0 {
		cfg.callTimeout = DefaultCallTimeout
	}

	return &Ordo{
		cfg:        cfg,
		stageNames: make(map[string]struct{}),
	}, nil
}

func (o *Ordo) reserveName(name string) error {
	if strings.TrimSpace(name) == "" {
		return fmt.Errorf("%w: stage name is required", ErrInvalidConfig)
	}
	if _, exists := o.stageNames[name]; exists {
		return fmt.Errorf("%w: duplicate stage name %q", ErrInvalidConfig, name)
	}
	o.stageNames[name] = struct{}{}
	return nil
}

// AddAction registers a deterministic code stage (splitting, aggregation, image generation, or persistence).
// Actions may be registered before or after AddFinalize.
func (o *Ordo) AddAction(name string, fn ActionFunc) error {
	if fn == nil {
		return fmt.Errorf("%w: action %q requires a non-nil function", ErrInvalidConfig, name)
	}
	if err := o.reserveName(name); err != nil {
		return err
	}
	o.stages = append(o.stages, registeredStage{
		name:   name,
		kind:   StageAction,
		action: fn,
	})
	return nil
}

// AddStep registers a standard evaluated stage (single or parallel per-item execution).
func (o *Ordo) AddStep(step Step) error {
	if o.hasFinalized {
		return fmt.Errorf("%w: cannot register Step %q after Finalize; only Action stages may follow Finalize", ErrInvalidConfig, step.Name)
	}
	normalized, err := o.validateStep(step)
	if err != nil {
		return err
	}
	if err := o.reserveName(normalized.Name); err != nil {
		return err
	}
	o.stages = append(o.stages, registeredStage{
		name: normalized.Name,
		kind: StageStep,
		step: &normalized,
	})
	return nil
}

// AddExplore registers a bounded breadth-controlled exploration stage.
func (o *Ordo) AddExplore(exp Explore) error {
	if o.hasFinalized {
		return fmt.Errorf("%w: cannot register Explore %q after Finalize; only Action stages may follow Finalize", ErrInvalidConfig, exp.Name)
	}
	compiled, err := o.validateExplore(exp)
	if err != nil {
		return err
	}
	if err := o.reserveName(compiled.spec.Name); err != nil {
		return err
	}
	o.stages = append(o.stages, registeredStage{
		name:    compiled.spec.Name,
		kind:    StageExplore,
		explore: compiled,
	})
	return nil
}

// AddFinalize registers the single-pass final polishing stage (1 polish + 1 mechanical check only).
// At most one Finalize stage may be registered, and only deterministic Action stages may follow it.
func (o *Ordo) AddFinalize(fin Finalize) error {
	if o.hasFinalized {
		return fmt.Errorf("%w: Finalize stage already registered", ErrInvalidConfig)
	}
	normalized, err := o.validateFinalize(fin)
	if err != nil {
		return err
	}
	if err := o.reserveName(normalized.Name); err != nil {
		return err
	}
	o.hasFinalized = true
	o.stages = append(o.stages, registeredStage{
		name:     normalized.Name,
		kind:     StageFinalize,
		finalize: &normalized,
	})
	return nil
}

func (o *Ordo) validateStep(s Step) (Step, error) {
	if strings.TrimSpace(s.Name) == "" {
		return Step{}, fmt.Errorf("%w: step name is required", ErrInvalidConfig)
	}
	if strings.TrimSpace(s.Goal) == "" {
		return Step{}, fmt.Errorf("%w: step %q requires Goal", ErrInvalidConfig, s.Name)
	}
	if strings.TrimSpace(s.Instruction) == "" {
		return Step{}, fmt.Errorf("%w: step %q requires Instruction", ErrInvalidConfig, s.Name)
	}
	if s.Connector == nil {
		s.Connector = o.cfg.defaultConnector
	}
	if s.Connector == nil {
		return Step{}, fmt.Errorf("%w: step %q requires Connector (or WithDefaultConnector)", ErrInvalidConfig, s.Name)
	}
	if s.Validate == nil && s.Review == nil {
		return Step{}, fmt.Errorf("%w: step %q requires Validate and/or Review", ErrInvalidConfig, s.Name)
	}
	if len(s.OutputSchema) > 0 {
		if err := validateJSON("step "+s.Name+" output_schema", s.OutputSchema); err != nil {
			return Step{}, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
		}
	}
	if len(s.StageContext) > 0 {
		if err := validateJSON("step "+s.Name+" stage_context", s.StageContext); err != nil {
			return Step{}, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
		}
	}
	if s.MaxAttempts < 0 {
		return Step{}, fmt.Errorf("%w: step %q MaxAttempts must be >= 0", ErrInvalidConfig, s.Name)
	}
	if s.MaxAttempts == 0 {
		s.MaxAttempts = o.cfg.maxAttempts
	}
	if s.Review != nil {
		rev := *s.Review
		if rev.Connector == nil {
			rev.Connector = o.cfg.defaultReviewConnector
		}
		if rev.Connector == nil {
			return Step{}, fmt.Errorf("%w: step %q Review requires Connector (or WithDefaultReviewConnector)", ErrInvalidConfig, s.Name)
		}
		if strings.TrimSpace(rev.Criteria) == "" {
			return Step{}, fmt.Errorf("%w: step %q Review requires Criteria", ErrInvalidConfig, s.Name)
		}
		s.Review = &rev
	}
	s.OutputSchema = bytes.Clone(s.OutputSchema)
	s.StageContext = bytes.Clone(s.StageContext)
	return s, nil
}

func (o *Ordo) validateExplore(exp Explore) (*compiledExplore, error) {
	if strings.TrimSpace(exp.Name) == "" {
		return nil, fmt.Errorf("%w: explore name is required", ErrInvalidConfig)
	}
	if strings.TrimSpace(exp.Step.Name) == "" {
		exp.Step.Name = exp.Name
	}
	step, err := o.validateStep(exp.Step)
	if err != nil {
		return nil, err
	}
	exp.Step = step

	if exp.MaxRounds < 0 {
		return nil, fmt.Errorf("%w: explore %q MaxRounds must be >= 0", ErrInvalidConfig, exp.Name)
	}
	if exp.MaxRounds == 0 {
		exp.MaxRounds = DefaultExploreMaxRounds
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
	if err := validateJSON("explore "+exp.Name+" coverage task_payload_schema", cov.TaskPayloadSchema); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}
	covSchema, err := buildCoverageOutputSchema(cov.TaskPayloadSchema)
	if err != nil {
		return nil, err
	}
	if len(cov.StageContext) > 0 {
		if err := validateJSON("explore "+exp.Name+" coverage stage_context", cov.StageContext); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
		}
	}
	cov.TaskPayloadSchema = bytes.Clone(cov.TaskPayloadSchema)
	cov.StageContext = bytes.Clone(cov.StageContext)
	exp.Coverage = cov

	return &compiledExplore{
		spec:           exp,
		coverageSchema: covSchema,
	}, nil
}

func (o *Ordo) validateFinalize(f Finalize) (Finalize, error) {
	if strings.TrimSpace(f.Name) == "" {
		return Finalize{}, fmt.Errorf("%w: finalize name is required", ErrInvalidConfig)
	}
	if strings.TrimSpace(f.Goal) == "" {
		return Finalize{}, fmt.Errorf("%w: finalize %q requires Goal", ErrInvalidConfig, f.Name)
	}
	if strings.TrimSpace(f.Instruction) == "" {
		return Finalize{}, fmt.Errorf("%w: finalize %q requires Instruction", ErrInvalidConfig, f.Name)
	}
	if f.Connector == nil {
		f.Connector = o.cfg.defaultConnector
	}
	if f.Connector == nil {
		return Finalize{}, fmt.Errorf("%w: finalize %q requires Connector (or WithDefaultConnector)", ErrInvalidConfig, f.Name)
	}
	if f.Validate == nil {
		return Finalize{}, fmt.Errorf("%w: finalize %q requires Validate (mechanical validation)", ErrInvalidConfig, f.Name)
	}
	if len(f.OutputSchema) > 0 {
		if err := validateJSON("finalize "+f.Name+" output_schema", f.OutputSchema); err != nil {
			return Finalize{}, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
		}
	}
	if len(f.StageContext) > 0 {
		if err := validateJSON("finalize "+f.Name+" stage_context", f.StageContext); err != nil {
			return Finalize{}, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
		}
	}
	f.OutputSchema = bytes.Clone(f.OutputSchema)
	f.StageContext = bytes.Clone(f.StageContext)
	return f, nil
}

// Run executes all registered stages sequentially starting from input JSON.
// It always returns the in-memory RunResult (stages and executions) so the application
// can inspect or persist execution logs independently of business data persistence.
func (o *Ordo) Run(ctx context.Context, input json.RawMessage) (RunResult, error) {
	if err := ctx.Err(); err != nil {
		return RunResult{Status: StatusError, Error: err.Error()}, err
	}
	if len(o.stages) == 0 {
		err := fmt.Errorf("%w: at least one stage must be registered before Run", ErrInvalidConfig)
		return RunResult{Status: StatusError, Error: err.Error()}, err
	}
	if err := validateJSON("workflow input", input); err != nil {
		return RunResult{Status: StatusError, Error: err.Error()}, err
	}
	return o.executeRun(ctx, generateRunID(), input)
}

func generateRunID() string {
	var b [12]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("run-%d", time.Now().UnixNano())
	}
	return "run-" + hex.EncodeToString(b[:])
}
