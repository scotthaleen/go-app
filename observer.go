package app

import (
	"context"
	"time"
)

// Phase identifies the component callback that completed.
type Phase string

const (
	PhaseStart Phase = "start"
	PhaseStop  Phase = "stop"
)

// Event reports one completed callback, including failed attempts and retries.
type Event struct {
	Component string
	Phase     Phase
	Duration  time.Duration
	Err       error
}

// WithObserver sets a synchronous callback observer. It must be quick,
// concurrency-safe and must not call lifecycle methods. Late startup callbacks
// may report after a shutdown deadline. A nil observer disables observation.
func WithObserver(fn func(Event)) Option {
	return func(a *App) { a.observer = fn }
}

func (a *App) invoke(ctx context.Context, c *Component, phase Phase, fn ComponentFunc) error {
	if a.observer == nil {
		return fn(ctx)
	}
	start := time.Now()
	err := fn(ctx)
	a.observer(Event{Component: c.Name(), Phase: phase, Duration: time.Since(start), Err: err})
	return err
}
