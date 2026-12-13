package taskflow

import (
	"errors"
	"sync/atomic"
	"testing"
)

func TestPoolExecutionTasks(t *testing.T) {
	var executed atomic.Int32
	pool := NewPool(3, 10)
	defer pool.Close()

	for range 10 {
		err := pool.Submit(func() error {
			executed.Add(1)
			return nil
		})

		if err != nil {
			t.Fatalf("test failed at sumbiting task. %v", err)
		}
	}

	pool.Wait()

	if got := executed.Load(); got != 10 {
		t.Fatalf("expected 10 executed tasks, got %d", got)
	}
}

func TestPoolRejectsTasksAfterClose(t *testing.T) {
	pool := NewPool(2, 5)

	pool.Close()

	err := pool.Submit(func() error {
		return nil
	})

	if !errors.Is(err, ErrorPoolClosed) {
		t.Fatalf("expected ErrPoolClosed, got %v", err)
	}
}

func TestPoolWaitsForTasks(t *testing.T) {
	pool := NewPool(2, 5)
	defer pool.Close()

	var executed atomic.Int32

	for range 5 {
		_ = pool.Submit(func() error {
			executed.Add(1)
			return nil
		})
	}

	pool.Wait()

	if executed.Load() != 5 {
		t.Fatal("not all tasks completed")
	}
}

func TestPoolRejectsNilTask(t *testing.T) {
	pool := NewPool(2, 4)
	defer pool.Close()

	err := pool.Submit(nil)

	if !errors.Is(err, ErrorNilTask) {
		t.Fatalf("expected ErrorNilTasl, got %v", err)
	}
}

func FuzzPoolWorkerSizeValidation(f *testing.F) {
	f.Add(0)
	f.Add(-1)
	f.Add(-100)

	f.Fuzz(func(t *testing.T, input int) {
		defer func() {
			if r := recover(); r == nil {
				t.Fatalf("expected pool creation to fail with %d worker value", input)
			}
		}()

		_ = NewPool(input, 3)
	})
}

func FuzzPoolTaskQueueSizeValidation(f *testing.F) {
	f.Add(-1)
	f.Add(-100)

	f.Fuzz(func(t *testing.T, input int) {
		defer func() {
			if r := recover(); r == nil {
				t.Fatalf("expected to panic with %d task queue size", input)
			}
		}()

		_ = NewPool(1, input)
	})
}
