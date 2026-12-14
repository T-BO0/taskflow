package taskflow

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPoolExecutionTasks(t *testing.T) {
	var executed atomic.Int32
	pool, err := NewPool(3, 10)
	if err != nil {
		t.Fatalf("faied to create pool, %v", err)
	}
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
	pool, err := NewPool(2, 5)
	if err != nil {
		t.Fatalf("faied to create pool, %v", err)
	}
	pool.Close()

	err = pool.Submit(func() error {
		return nil
	})

	if !errors.Is(err, ErrPoolClosed) {
		t.Fatalf("expected ErrPoolClosed, got %v", err)
	}
}

func TestPoolWaitsForTasks(t *testing.T) {
	pool, err := NewPool(2, 5)
	if err != nil {
		t.Fatalf("faied to create pool, %v", err)
	}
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
	pool, err := NewPool(2, 4)
	if err != nil {
		t.Fatalf("")
	}
	defer pool.Close()

	err = pool.Submit(nil)

	if !errors.Is(err, ErrNilTask) {
		t.Fatalf("expected ErrorNilTasl, got %v", err)
	}
}

func FuzzPoolWorkerSizeValidation(f *testing.F) {
	f.Add(0)
	f.Add(-1)
	f.Add(-100)
	f.Add(1)
	f.Add(100)

	f.Fuzz(func(t *testing.T, input int) {
		pool, err := NewPool(input, 3)
		if input <= 0 {
			require.Error(t, err)
		} else {
			require.NoError(t, err)
			require.NotEmpty(t, pool)
		}
	})
}

func FuzzPoolTaskQueueSizeValidation(f *testing.F) {
	f.Add(-1)
	f.Add(-100)
	f.Add(0)
	f.Add(1)
	f.Add(100)

	f.Fuzz(func(t *testing.T, input int) {
		pool, err := NewPool(1, input)

		if input < 0 {
			require.Error(t, err)
		} else {
			require.NoError(t, err)
			require.NotEmpty(t, pool)
		}
	})
}

func TestPoolMaxConcurency(t *testing.T) {
	workerCount := 3
	queueSize := 10
	var counter atomic.Int32
	var maxCounter atomic.Int32
	updateMaxCounter := func(value int32) {
		for {
			current := maxCounter.Load()
			if value <= current {
				return
			}

			if maxCounter.CompareAndSwap(current, value) {
				return
			}
		}
	}

	pool, err := NewPool(workerCount, queueSize)
	if err != nil {
		t.Fatalf("failed to create pool, %v", err)
	}
	defer pool.Close()

	for range queueSize {
		err := pool.Submit(func() error {
			current := counter.Add(1)
			updateMaxCounter(current)

			defer counter.Add(-1)
			time.Sleep(time.Millisecond * 500)

			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	pool.Wait()

	if got := maxCounter.Load(); got > int32(workerCount) {
		t.Fatalf("expected max concurency not to be > %d but was %d", workerCount, got)
	}

	if got := maxCounter.Load(); got != int32(workerCount) {
		t.Fatalf("expected concurency to reach %d but found %d", workerCount, got)
	}
}
