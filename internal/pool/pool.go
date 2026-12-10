package pool

import (
	"context"
	"sync"
)

// Shared enforces a single concurrency limit across an entire workflow run,
// including nested exploration sub-stages. Only returned errors (fatal/cancel)
// abort sibling workers.
type Shared struct {
	sem chan struct{}
}

// New creates a Shared pool capped at parallelism concurrent workers.
func New(parallelism int) *Shared {
	return &Shared{
		sem: make(chan struct{}, parallelism),
	}
}

// Run executes fn for indices 0..count-1 with at most parallelism goroutines in flight.
func (p *Shared) Run(
	ctx context.Context,
	count int,
	fn func(ctx context.Context, index int) error,
) error {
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
