package main

import (
	"context"
	"testing"
)

func TestStartTaskReturnsInitialSnapshot(t *testing.T) {
	m := NewTaskManager()
	ctx, cancel := context.WithCancel(t.Context())
	cancel() // The worker can update the task immediately after launch.
	for range 100 {
		task := m.StartTask(ctx, "test")
		if !task.Running || !task.StoppedAt.IsZero() || task.Ticks != 0 {
			t.Errorf("unexpected initial task: %+v", task)
		}
	}
	if err := m.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
}
