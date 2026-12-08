package ordo

import (
	"context"
	"sync"
)

// runParallel executes fn for indices 0..count-1 with at most parallelism concurrent goroutines.
// Results preserve input index order. The first non-nil error cancels remaining work.
func runParallel[T any](
	ctx context.Context,
	parallelism int,
	count int,
	fn func(ctx context.Context, index int) (T, error),
) ([]T, error) {
	if count == 0 {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	results := make([]T, count)
	sem := make(chan struct{}, parallelism)

	var (
		wg       sync.WaitGroup
		errOnce  sync.Once
		firstErr error
	)
	setErr := func(err error) {
		errOnce.Do(func() {
			firstErr = err
			cancel()
		})
	}

Loop:
	for i := range count {
		select {
		case <-runCtx.Done():
			setErr(runCtx.Err())
			break Loop
		case sem <- struct{}{}:
			if err := runCtx.Err(); err != nil {
				<-sem
				setErr(err)
				break Loop
			}
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				defer func() { <-sem }()
				res, err := fn(runCtx, idx)
				if err != nil {
					setErr(err)
					return
				}
				results[idx] = res
			}(i)
		}
	}

	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	return results, nil
}
