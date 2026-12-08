package ordo

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
)

const (
	// DefaultParallelism is the default maximum number of concurrent worker goroutines.
	DefaultParallelism = 16
	// DefaultMaxStageRounds is the default maximum processing-evaluation rounds per normal stage (1 initial + 2 retries).
	DefaultMaxStageRounds = 3
	// DefaultMaxLoopbackRounds is the default maximum evaluation rounds per loopback stage (1 initial + 2 loopbacks).
	DefaultMaxLoopbackRounds = 3
)

type config struct {
	parallelism       int
	maxStageRounds    int
	maxLoopbackRounds int
}

// Option configures an Ordo instance at initialization.
type Option func(*config)

// WithParallelism sets the maximum concurrent worker goroutines (0 uses DefaultParallelism).
func WithParallelism(n int) Option {
	return func(c *config) {
		c.parallelism = n
	}
}

// WithMaxStageRounds sets the maximum processing-evaluation rounds per normal stage (0 uses DefaultMaxStageRounds).
func WithMaxStageRounds(n int) Option {
	return func(c *config) {
		c.maxStageRounds = n
	}
}

// WithMaxLoopbackRounds sets the maximum evaluation rounds per loopback stage (0 uses DefaultMaxLoopbackRounds).
func WithMaxLoopbackRounds(n int) Option {
	return func(c *config) {
		c.maxLoopbackRounds = n
	}
}

// Ordo orchestrates Planner-Worker execution across registered stages.
// Register stages with AddStage / AddMechanicalStage before calling Run.
type Ordo struct {
	planner *planner
}

// NewOrdo constructs and validates a new Ordo workflow orchestrator.
func NewOrdo(opts ...Option) (*Ordo, error) {
	cfg := config{}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	if cfg.parallelism < 0 {
		return nil, fmt.Errorf("%w: parallelism must be >= 0", ErrInvalidConfig)
	}
	if cfg.maxStageRounds < 0 {
		return nil, fmt.Errorf("%w: maxStageRounds must be >= 0", ErrInvalidConfig)
	}
	if cfg.maxLoopbackRounds < 0 {
		return nil, fmt.Errorf("%w: maxLoopbackRounds must be >= 0", ErrInvalidConfig)
	}

	if cfg.parallelism == 0 {
		cfg.parallelism = DefaultParallelism
	}
	if cfg.maxStageRounds == 0 {
		cfg.maxStageRounds = DefaultMaxStageRounds
	}
	if cfg.maxLoopbackRounds == 0 {
		cfg.maxLoopbackRounds = DefaultMaxLoopbackRounds
	}

	return &Ordo{
		planner: &planner{
			stageIndex:        make(map[string]int),
			parallelism:       cfg.parallelism,
			maxStageRounds:    cfg.maxStageRounds,
			maxLoopbackRounds: cfg.maxLoopbackRounds,
		},
	}, nil
}

// AddStage registers an evaluated workflow stage.
// By default, evaluation failure retries the stage up to maxStageRounds.
// Pass WithLoopback to make this stage a workflow-level evaluation point that loops back to an earlier stage on failure.
func (o *Ordo) AddStage(name, goal string, worker Worker, evaluator Evaluator, opts ...StageOption) error {
	s := stage{
		name:      name,
		goal:      goal,
		worker:    worker,
		evaluator: evaluator,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&s)
		}
	}
	return o.addStage(s)
}

// AddMechanicalStage registers a mechanical stage (such as persistence or deterministic transformation)
// that requires no evaluation.
func (o *Ordo) AddMechanicalStage(name string, worker Worker, opts ...StageOption) error {
	s := stage{
		name:     name,
		skipGoal: true,
		worker:   worker,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&s)
		}
	}
	return o.addStage(s)
}

func (o *Ordo) addStage(s stage) error {
	if err := validateStage(s); err != nil {
		return err
	}
	if _, exists := o.planner.stageIndex[s.name]; exists {
		return fmt.Errorf("%w: duplicate stage name %q", ErrInvalidConfig, s.name)
	}
	if s.loopback {
		if len(o.planner.stages) == 0 {
			return fmt.Errorf("%w: loopback stage %q requires at least one preceding stage", ErrInvalidConfig, s.name)
		}
		if target := strings.TrimSpace(s.loopbackTarget); target != "" {
			if _, ok := o.planner.stageIndex[target]; !ok {
				return fmt.Errorf("%w: loopback target %q is not a registered preceding stage", ErrUnknownStage, s.loopbackTarget)
			}
		}
	}
	o.planner.stageIndex[s.name] = len(o.planner.stages)
	o.planner.stages = append(o.planner.stages, s)
	return nil
}

// Run executes the registered stages starting from input JSON until all stages complete,
// quality limits are exhausted, or a system error occurs.
func (o *Ordo) Run(ctx context.Context, input json.RawMessage) (Outcome, error) {
	if err := ctx.Err(); err != nil {
		return Outcome{}, err
	}
	if len(o.planner.stages) == 0 {
		return Outcome{}, fmt.Errorf("%w: at least one stage must be registered before Run", ErrInvalidConfig)
	}
	if err := validateJSON("workflow input", input); err != nil {
		return Outcome{}, err
	}
	return o.planner.run(ctx, input)
}
