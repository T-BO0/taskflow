package taskflow

import (
	"context"
	"errors"
	"sync"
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
		err := pool.Submit(context.Background(), func(ctx context.Context) error {
			executed.Add(1)
			return nil
		})

		if err != nil {
			t.Fatalf("test failed at sumbiting task. %v", err)
		}
	}

	err = pool.Wait()
	require.NoError(t, err)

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

	err = pool.Submit(context.Background(), func(ctx context.Context) error {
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
		_ = pool.Submit(context.Background(), func(ctx context.Context) error {
			executed.Add(1)
			return nil
		})
	}

	err = pool.Wait()
	require.NoError(t, err)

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

	err = pool.Submit(context.Background(), nil)

	if !errors.Is(err, ErrNilTask) {
		t.Fatalf("expected ErrorNilTasl, got %v", err)
	}
}

func TestPoolRejectsNilTaskContext(t *testing.T) {
	pool, err := NewPool(2, 4)
	if err != nil {
		t.Fatalf("")
	}
	defer pool.Close()

	var ctx context.Context //nil
	err = pool.Submit(ctx, func(ctx context.Context) error {
		return nil
	})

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
		for maxCounter.Load() < int32(workerCount) {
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

	started := make(chan struct{})
	for range queueSize {
		err := pool.Submit(context.Background(), func(ctx context.Context) error {
			<-started
			current := counter.Add(1)
			updateMaxCounter(current)
			time.Sleep(time.Millisecond * 100)

			defer counter.Add(-1)

			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	close(started)
	err = pool.Wait()
	require.NoError(t, err)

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

	err = pool.Submit(context.Background(), func(ctx context.Context) error {
		return errors.New("failed task!")
	})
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
		err = pool.Submit(context.Background(), func(ctx context.Context) error {
			return errors.New("task failed")
		})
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
		err = pool.Submit(context.Background(), func(ctx context.Context) error {
			return nil
		})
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
		err = pool.Submit(context.Background(), func(ctx context.Context) error {
			current := counter.Add(1)
			updateMaxCounter(current)

			defer counter.Add(-1)
			defer completed.Add(1)
			time.Sleep(time.Millisecond * 500)

			return ErrTaskFailure
		})
		if err != nil {
			t.Fatalf("failed to submit succ tasks %v", err)
		}

	}

	for range 3 {
		err = pool.Submit(context.Background(), func(ctx context.Context) error {
			current := counter.Add(1)
			updateMaxCounter(current)

			defer counter.Add(-1)
			defer completed.Add(1)
			time.Sleep(time.Millisecond * 500)

			return nil
		})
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
		err = pool.Submit(context.Background(), func(ctx context.Context) error {
			return nil
		})
		if err != nil {
			t.Fatalf("failed to submit task %v", err)
		}
	}

	err = pool.Submit(context.Background(), func(ctx context.Context) error {
		return errTaskOne
	})
	if err != nil {
		t.Fatalf("failed to submit first failed task %v", err)
	}

	err = pool.Submit(context.Background(), func(ctx context.Context) error {
		return errTaskTwo
	})
	if err != nil {
		t.Fatalf("failed to submit second failed task %v", err)
	}

	err = pool.Submit(context.Background(), func(ctx context.Context) error {
		return errTaskThree
	})
	if err != nil {
		t.Fatalf("failed to submit third failed task %v", err)
	}

	err = pool.Wait()

	assert.ErrorIs(t, err, errTaskOne)
	assert.ErrorIs(t, err, errTaskTwo)
	assert.ErrorIs(t, err, errTaskThree)
}

func TestPoolTaskContextCancellation(t *testing.T) {
	pool, err := NewPool(1, 1)
	if err != nil {
		t.Fatalf("failed to create pool %v", err)
	}
	defer pool.Close()

	ctx, cancel := context.WithCancel(context.Background())
	err = pool.Submit(ctx, func(ctx context.Context) error {
		time.Sleep(time.Millisecond * 500)
		return ctx.Err()
	})
	if err != nil {
		t.Fatalf("failed to submit %v", err)
	}
	cancel()
	err = pool.Wait()
	if err != nil {
		require.ErrorIs(t, err, context.Canceled)
	} else {
		t.Fatalf("failed to detect cancelation")
	}
}

func TestPoolRejectsCancelledContext(t *testing.T) {
	pool, err := NewPool(1, 1)
	if err != nil {
		t.Fatalf("failed to create pool %v", err)
	}
	defer pool.Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err = pool.Submit(ctx, func(ctx context.Context) error {
		time.Sleep(time.Millisecond * 500)
		return nil
	})
	if err != nil {
		require.ErrorIs(t, err, ErrCtxCanceled)
	}
}

func TestPoolTaskReceivesContext(t *testing.T) {
	type KEY struct {
	}
	key := &KEY{}
	value := "task with value"
	ctxv := context.WithValue(context.Background(), key, value)
	ctxChan := make(chan any)
	pool, err := NewPool(1, 1)
	if err != nil {
		t.Fatalf("failed to create pool %v", err)
	}
	defer pool.Close()

	err = pool.Submit(ctxv, func(ctx context.Context) error {
		ctxChan <- ctxv.Value(key)
		return nil
	})
	require.NoError(t, err)

	val := <-ctxChan
	require.Equal(t, val, value)

	if err = pool.Wait(); err != nil {
		t.Fatalf("failed to proccess task")
	}
}

func TestPoolContinuesAfterTaskCancellation(t *testing.T) {
	pool, err := NewPool(2, 5)
	require.NoError(t, err)
	defer pool.Close()

	var cointer atomic.Int32
	ctx, cancel := context.WithCancel(context.Background())
	err = pool.Submit(ctx, func(ctx context.Context) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
			cointer.Add(1)
			return nil
		}
	})
	require.NoError(t, err)
	cancel()

	for range 4 {
		err = pool.Submit(context.Background(), func(ctx context.Context) error {
			time.Sleep(time.Millisecond * 500)
			cointer.Add(1)
			return nil
		})
		require.NoError(t, err)
	}

	err = pool.Wait()
	require.Error(t, err)

	require.Equal(t, cointer.Load(), int32(4))
}

func TestTaskCenceledUponTimeout(t *testing.T) {
	timeout := time.Millisecond * 10
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	pool, err := NewPool(1, 0)
	require.NoError(t, err)
	defer pool.Close()

	err = pool.Submit(ctx, func(ctx context.Context) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(timeout * 2):
			return nil
		}
	})
	require.NoError(t, err)

	err = pool.Wait()
	require.Error(t, err)
	require.ErrorIs(t, err, context.DeadlineExceeded)

}

func TestTaskFinishesBeforeTimeout(t *testing.T) {
	timeout := time.Millisecond * 10
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	pool, err := NewPool(1, 0)
	require.NoError(t, err)
	defer pool.Close()

	err = pool.Submit(ctx, func(ctx context.Context) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(timeout / 2):
			return nil
		}
	})
	require.NoError(t, err)

	err = pool.Wait()
	require.NoError(t, err)
}

func TestPoolContinuesAfterOneTaskIsExidsTimeout(t *testing.T) {
	tomeout := time.Millisecond * 10
	ctx1, cancel := context.WithTimeout(context.Background(), tomeout)
	defer cancel()

	pool, err := NewPool(2, 3)
	require.NoError(t, err)
	defer pool.Close()

	err = pool.Submit(ctx1, func(ctx context.Context) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(tomeout * 2):
			return nil
		}
	})
	require.NoError(t, err)

	timeout2 := tomeout * 4
	ctx2, cancel2 := context.WithTimeout(context.Background(), timeout2)
	defer cancel2()
	err = pool.Submit(ctx2, func(ctx context.Context) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(timeout2 / 2):
			return nil
		}
	})
	require.NoError(t, err)

	err = pool.Wait()
	require.Error(t, err)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	type multiError interface {
		Unwrap() []error
	}
	var target multiError
	if !errors.As(err, &target) {
		t.Fatal(err)
	}

	require.Len(t, target.Unwrap(), 1)
}

func TestConcurrentShutdown(t *testing.T) {
	wg := sync.WaitGroup{}
	pool, err := NewPool(3, 3)
	require.NoError(t, err)

	for range 10 {
		wg.Go(func() {
			grerr := pool.ShutDown(context.Background())
			require.NoError(t, grerr)
		})
	}
	wg.Wait()
}

func TestShutdownWithDifferentContexts(t *testing.T) {
	ctx1, cancel1 := context.WithTimeout(context.Background(), time.Millisecond*5)
	defer cancel1()
	ctx2, cancel2 := context.WithTimeout(context.Background(), time.Second*3)
	defer cancel2()

	pool, err := NewPool(3, 3)
	require.NoError(t, err)

	start := make(chan struct{})
	release := make(chan struct{})

	err = pool.Submit(context.Background(), func(ctx context.Context) error {
		close(start)
		<-release
		return nil
	})
	require.NoError(t, err)

	<-start

	routineone := make(chan error, 1)
	go func() {
		routineone <- pool.ShutDown(ctx1)
	}()

	routinetwo := make(chan error, 1)
	go func() {
		routinetwo <- pool.ShutDown(ctx2)
	}()

	err = <-routineone
	require.ErrorIs(t, err, context.DeadlineExceeded)
	close(release)

	err = <-routinetwo
	require.NoError(t, err)
}

func TestTaskShouldCancelFromPoolContext(t *testing.T) {
	pool, err := NewPool(3, 3)
	require.NoError(t, err)

	start := make(chan struct{})
	release := make(chan struct{})

	err = pool.Submit(context.Background(), func(ctx context.Context) error {
		close(start)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	require.NoError(t, err)

	<-start
	err = pool.ShutDownNow(context.Background())
	require.NoError(t, err)
	close(release)

	err = pool.Wait()
	require.ErrorIs(t, err, context.Canceled)
}

func TestQueuedTasksAreSkipped(t *testing.T) {
	pool, err := NewPool(1, 3)
	require.NoError(t, err)
	var counter atomic.Int32

	start := make(chan struct{})

	for range 3 {
		err = pool.Submit(context.Background(), func(ctx context.Context) error {

			select {
			case <-start:
				counter.Add(1)
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		require.NoError(t, err)
	}

	err = pool.ShutDownNow(context.Background())
	require.NoError(t, err)
	close(start)

	require.Equal(t, counter.Load(), int32(0))

	// <<< one task might be in proccess and get canceled while others will be skipped
	// <<< some cases worker might not pick that task fast enough and every task will be skipped
	// <<< so 0 or 1 task can be picked by worker
	err = pool.Wait()
	type multiError interface {
		Unwrap() []error
	}

	var target multiError

	if !errors.As(err, &target) {
		require.NoError(t, err)
	} else {
		require.Len(t, target.Unwrap(), 1)
	}
	// >>>
	// >>>
	// >>>
}

func TestMultipleShutdownCallsDoNotPanic(t *testing.T) {
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("expected multiple shutdown not to panic %v", r)
		}
	}()

	pool, err := NewPool(1, 1)
	require.NoError(t, err)

	start := make(chan struct{})
	err = pool.Submit(context.Background(), func(ctx context.Context) error {
		close(start)
		<-ctx.Done()
		return ctx.Err()
	})
	require.NoError(t, err)

	<-start
	err = pool.ShutDownNow(context.Background())
	require.NoError(t, err)
	err = pool.ShutDownNow(context.Background())
	require.NoError(t, err)

	err = pool.Wait()
	require.ErrorIs(t, err, context.Canceled)
}
