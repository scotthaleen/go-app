package app

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

func TestShutdownCause(t *testing.T) {
	a := New(t.Context())
	failure := errors.New("worker failed")
	MustGet[RequestShutdownCauseFunc](a.Context())(failure)
	a.RequestShutdown()
	if context.Cause(MustGet[RuntimeContext](a.Context()).Context) != failure {
		t.Fatal("first cause lost")
	}
	b := New(t.Context())
	MustGet[RequestShutdownFunc](b.Context())()
	if context.Cause(b.Context()) != context.Canceled {
		t.Fatal("unexpected normal shutdown cause")
	}
}

func TestObserveRollback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var events []Event
		failure := errors.New("unavailable")
		a := New(t.Context(), WithObserver(func(e Event) { events = append(events, e) }),
			WithComponent(NewComponent(WithName("store"))),
			WithComponent(NewComponent(WithName("server"), WithOnStart(func(context.Context) error { time.Sleep(time.Second); return failure }))))
		if err := a.Start(t.Context()); !errors.Is(err, failure) || !errors.Is(context.Cause(a.Context()), failure) {
			t.Fatal(err)
		}
		if len(events) != 3 || events[0].Phase != PhaseStart || events[1] != (Event{"server", PhaseStart, time.Second, failure}) || events[2].Component != "store" || events[2].Phase != PhaseStop {
			t.Fatal(events)
		}
	})
}
