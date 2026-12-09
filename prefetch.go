package tszarr

import (
	"context"
	"sync"
)

// job produces one result of an ordered read.
type job[T any] func(ctx context.Context) (T, error)

// result is the outcome of one job.
type result[T any] struct {
	value T
	err   error
}

// readOrdered runs the jobs that next returns, up to ahead at a time, and
// passes their results to yield in the order next returned them. It stops
// at the first error, which it passes to yield with the zero value, when
// yield returns false, and when ctx ends. The error of ctx replaces the
// error of a job that ctx canceled. It returns after every job it started
// has returned.
func readOrdered[T any](ctx context.Context, ahead int,
	next func() (job[T], bool), yield func(T, error) bool) {
	var zero T
	readCtx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer func() {
		cancel()
		workers.Wait()
	}()

	var pending []chan result[T]
	launch := func() {
		run, ok := next()
		if !ok {
			return
		}
		out := make(chan result[T], 1)
		pending = append(pending, out)
		workers.Add(1)
		go func() {
			defer workers.Done()
			value, err := run(readCtx)
			out <- result[T]{value, err}
		}()
	}
	for range max(ahead, 1) {
		launch()
	}
	for len(pending) > 0 {
		if err := ctx.Err(); err != nil {
			yield(zero, err)
			return
		}
		var got result[T]
		select {
		case got = <-pending[0]:
		case <-ctx.Done():
			yield(zero, ctx.Err())
			return
		}
		pending = pending[1:]
		if got.err != nil {
			if err := ctx.Err(); err != nil {
				got.err = err
			}
			yield(zero, got.err)
			return
		}
		launch()
		if !yield(got.value, nil) {
			return
		}
	}
}
