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

// WithDefaultConnector sets the fallback execution Connector for ModelSteps.
func WithDefaultConnector(conn Connector) Option {
	return func(c *config) {
		c.defaultConnector = conn
	}
}

// WithDefaultReviewConnector sets the fallback Connector for Reviews.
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

// ModelStep defines a model-backed stage.
//
// Execution mode is always explicit:
//   - Parallel mode: set Tasks to enqueue []Item for parallel execution; stage output is the JSON array of accepted Items.
//   - Single mode: omit Tasks (optionally set Input; defaults to run.LastOutput()); stage output is the single accepted JSON.
//
// For a final single-pass polish stage (no retries, no LLM review), register a normal ModelStep with MaxAttempts: 1 and Review: nil.
type ModelStep struct {
	Name         string
	Goal         string
	Connector    Connector
	Instruction  string
	OutputSchema json.RawMessage
	StageContext json.RawMessage
	WebSearch    bool
	Input        InputFunc
	Tasks        TasksFunc
	Validate     ValidateFunc
	Review       *Review
	Satisfied    SatisfiedFunc
	MaxAttempts  int

	outputValidator *compiledSchema
}

// Review configures the independent fatal-violation reviewer for a ModelStep.
type Review struct {
	Connector    Connector
	Criteria     string
	AllowDecline bool
}

// Ordo orchestrates a predefined-plan, fixed-stage AI system workflow.
type Ordo struct {
	cfg        config
	stages     []registeredStage
	stageNames map[string]struct{}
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

// AddFunc registers a deterministic Go function stage (pre-processing, aggregation, image generation, or persistence).
func (o *Ordo) AddFunc(name string, fn RunFunc) error {
	if fn == nil {
		return fmt.Errorf("%w: func stage %q requires a non-nil function", ErrInvalidConfig, name)
	}
	if err := o.reserveName(name); err != nil {
		return err
	}
	o.stages = append(o.stages, registeredStage{
		name: name,
		kind: StageFunc,
		fn:   fn,
	})
	return nil
}

// AddModel registers a model-backed stage (single execution via Input/default, or parallel queue execution via Tasks).
func (o *Ordo) AddModel(step ModelStep) error {
	normalized, err := o.validateModelStep(step)
	if err != nil {
		return err
	}
	if err := o.reserveName(normalized.Name); err != nil {
		return err
	}
	o.stages = append(o.stages, registeredStage{
		name:  normalized.Name,
		kind:  StageModel,
		model: &normalized,
	})
	return nil
}

func (o *Ordo) validateModelStep(s ModelStep) (ModelStep, error) {
	if strings.TrimSpace(s.Name) == "" {
		return ModelStep{}, fmt.Errorf("%w: model step name is required", ErrInvalidConfig)
	}
	if strings.TrimSpace(s.Goal) == "" {
		return ModelStep{}, fmt.Errorf("%w: model step %q requires Goal", ErrInvalidConfig, s.Name)
	}
	if strings.TrimSpace(s.Instruction) == "" {
		return ModelStep{}, fmt.Errorf("%w: model step %q requires Instruction", ErrInvalidConfig, s.Name)
	}
	if s.Input != nil && s.Tasks != nil {
		return ModelStep{}, fmt.Errorf("%w: model step %q cannot set both Input (single) and Tasks (parallel)", ErrInvalidConfig, s.Name)
	}
	if s.Connector == nil {
		s.Connector = o.cfg.defaultConnector
	}
	if s.Connector == nil {
		return ModelStep{}, fmt.Errorf("%w: model step %q requires Connector (or WithDefaultConnector)", ErrInvalidConfig, s.Name)
	}
	if len(s.OutputSchema) > 0 {
		validator, err := compileSchema("model step "+s.Name+" output_schema", s.OutputSchema)
		if err != nil {
			return ModelStep{}, err
		}
		s.outputValidator = validator
	}
	if s.outputValidator == nil && s.Validate == nil && s.Review == nil {
		return ModelStep{}, fmt.Errorf("%w: model step %q requires OutputSchema, Validate, and/or Review", ErrInvalidConfig, s.Name)
	}
	if len(s.StageContext) > 0 {
		if err := validateJSON("model step "+s.Name+" stage_context", s.StageContext); err != nil {
			return ModelStep{}, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
		}
	}
	if s.MaxAttempts < 0 {
		return ModelStep{}, fmt.Errorf("%w: model step %q MaxAttempts must be >= 0", ErrInvalidConfig, s.Name)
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
			return ModelStep{}, fmt.Errorf("%w: model step %q Review requires Connector (or WithDefaultReviewConnector)", ErrInvalidConfig, s.Name)
		}
		if strings.TrimSpace(rev.Criteria) == "" {
			return ModelStep{}, fmt.Errorf("%w: model step %q Review requires Criteria", ErrInvalidConfig, s.Name)
		}
		s.Review = &rev
	}
	s.OutputSchema = bytes.Clone(s.OutputSchema)
	s.StageContext = bytes.Clone(s.StageContext)
	return s, nil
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
