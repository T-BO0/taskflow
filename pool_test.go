package taskflow

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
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
		err := pool.Submit(func(ctx context.Context) error {
			executed.Add(1)
			return nil
		}, context.Background())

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

	err = pool.Submit(func(ctx context.Context) error {
		return nil
	}, context.Background())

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
		_ = pool.Submit(func(ctx context.Context) error {
			executed.Add(1)
			return nil
		}, context.Background())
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

	err = pool.Submit(nil, context.Background())

	if !errors.Is(err, ErrNilTask) {
		t.Fatalf("expected ErrorNilTasl, got %v", err)
	}
}

func TestPookRejectsNilTaskContext(t *testing.T) {
	pool, err := NewPool(2, 4)
	if err != nil {
		t.Fatalf("")
	}
	defer pool.Close()

	err = pool.Submit(func(ctx context.Context) error {
		return nil
	}, nil)

	if !errors.Is(err, ErrNilTaskContext) {
		t.Fatalf("expected ErrNilTaskContext, got %v", err)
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
		err := pool.Submit(func(ctx context.Context) error {
			current := counter.Add(1)
			updateMaxCounter(current)

			defer counter.Add(-1)
			time.Sleep(time.Millisecond * 500)

			return nil
		}, context.Background())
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

func TestPoolReturnsTaskErrors(t *testing.T) {
	pool, err := NewPool(1, 1)
	if err != nil {
		t.Fatalf("failed to create pool %v", err)
	}
	defer pool.Close()

	err = pool.Submit(func(ctx context.Context) error {
		return errors.New("failed task!")
	}, context.Background())
	if err != nil {
		t.Fatalf("failed to submit task %v", err)
	}
	err = pool.Wait()
	if err == nil {
		t.Fatalf("expected error %v", err)
	}
}

func TestPoolReturnsMultipleTaskErrors(t *testing.T) {
	pool, err := NewPool(3, 3)
	if err != nil {
		t.Fatalf("failed to create pool %v", err)
	}
	defer pool.Close()

	for range 3 {
		err = pool.Submit(func(ctx context.Context) error {
			return errors.New("task failed")
		}, context.Background())
		if err != nil {
			t.Fatalf("failed to submit task %v", err)
		}
	}

	err = pool.Wait()
	require.Error(t, err)
	require.Equal(t, len(pool.errs), 3)
}

func TestPoolWaitReturnsNilWhenAllTasksSucceed(t *testing.T) {
	pool, err := NewPool(3, 3)
	if err != nil {
		t.Fatalf("failed to create pool %v", err)
	}
	defer pool.Close()

	for range 3 {
		err = pool.Submit(func(ctx context.Context) error {
			return nil
		}, context.Background())
		if err != nil {
			t.Fatalf("failed to submit task %v", err)
		}
	}

	err = pool.Wait()
	if err != nil {
		t.Fatalf("wait should not return err when tasks complete succeed %v", err)
	}
}

func TestPoolWorkerContinuesAfterTaskReturnsError(t *testing.T) {
	var maxCounter atomic.Int32
	var counter atomic.Int32
	var completed atomic.Int32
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

	pool, err := NewPool(3, 6)
	if err != nil {
		t.Fatalf("failed to create pool %v", err)
	}
	defer pool.Close()

	for range 3 {
		err = pool.Submit(func(ctx context.Context) error {
			current := counter.Add(1)
			updateMaxCounter(current)

			defer counter.Add(-1)
			defer completed.Add(1)
			time.Sleep(time.Millisecond * 500)

			return ErrTaskFailure
		}, context.Background())
		if err != nil {
			t.Fatalf("failed to submit succ tasks %v", err)
		}

	}

	for range 3 {
		err = pool.Submit(func(ctx context.Context) error {
			current := counter.Add(1)
			updateMaxCounter(current)

			defer counter.Add(-1)
			defer completed.Add(1)
			time.Sleep(time.Millisecond * 500)

			return nil
		}, context.Background())
		if err != nil {
			t.Fatalf("failed to submit succ tasks %v", err)
		}
	}

	err = pool.Wait()
	if err == nil {
		t.Fatalf("expected error")
	}
	type multiError interface {
		Unwrap() []error
	}

	var target multiError

	if !errors.As(err, &target) {
		t.Fatal("expected multi-error")
	}

	assert.Equal(t, len(target.Unwrap()), 3)
	assert.Equal(t, completed.Load(), int32(6))
	assert.Equal(t, maxCounter.Load(), int32(3))
	for _, err := range target.Unwrap() {
		assert.ErrorIs(t, err, ErrTaskFailure)
	}
}

func TestPoolWaitReturnsAllErrors(t *testing.T) {
	errTaskOne := errors.New("task one failed")
	errTaskTwo := errors.New("task two failed")
	errTaskThree := errors.New("task three failed")

	pool, err := NewPool(3, 5)
	if err != nil {
		t.Fatalf("failed to create pool %v", err)
	}
	defer pool.Close()

	for range 2 {
		err = pool.Submit(func(ctx context.Context) error {
			return nil
		}, context.Background())
		if err != nil {
			t.Fatalf("failed to submit task %v", err)
		}
	}

	err = pool.Submit(func(ctx context.Context) error {
		return errTaskOne
	}, context.Background())
	if err != nil {
		t.Fatalf("failed to submit first failed task %v", err)
	}

	err = pool.Submit(func(ctx context.Context) error {
		return errTaskTwo
	}, context.Background())
	if err != nil {
		t.Fatalf("failed to submit second failed task %v", err)
	}

	err = pool.Submit(func(ctx context.Context) error {
		return errTaskThree
	}, context.Background())
	if err != nil {
		t.Fatalf("failed to submit third failed task %v", err)
	}

	err = pool.Wait()

	assert.ErrorIs(t, err, errTaskOne)
	assert.ErrorIs(t, err, errTaskTwo)
	assert.ErrorIs(t, err, errTaskThree)
}
