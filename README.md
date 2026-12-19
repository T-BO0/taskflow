# taskflow

A small worker pool library for Go. `taskflow` runs task functions concurrently on a fixed number of workers, lets each task carry its own `context.Context`, and collects errors returned by tasks.

## Installation

```bash
go get github.com/T-BO0/taskflow
```

Requires Go 1.25 or newer (see `go.mod`).

## Quick start

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/T-BO0/taskflow"
)

func main() {
	// 4 workers, queue capacity of 10 tasks
	pool, err := taskflow.NewPool(4, 10)
	if err != nil {
		panic(err)
	}
	defer pool.Close()

	for i := range 20 {
		id := i
		err := pool.Submit(context.Background(), func(ctx context.Context) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(50 * time.Millisecond):
			}
			if id == 7 {
				return fmt.Errorf("task %d failed", id)
			}
			fmt.Println("done", id)
			return nil
		})
		if err != nil {
			fmt.Println("submit failed:", err)
		}
	}

	// Wait blocks until all submitted tasks have finished and returns
	// a joined error containing every task error (or nil).
	if err := pool.Wait(); err != nil {
		fmt.Println("task errors:", err)
	}
}
```

## API reference

### `NewPool(workers, queueSize int) (*Pool, error)`

Creates a pool and starts `workers` goroutines.

- `workers` must be greater than `0`.
- `queueSize` must be `>= 0`. With `0`, the queue is unbuffered and `Submit` waits until a worker is ready to take the task.

### `(*Pool) Submit(ctx context.Context, task Task) error`

Queues a task for execution. `Task` is:

```go
type Task func(ctx context.Context) error
```

- Returns `ErrNilTask` if `task` is `nil`.
- Returns `ErrNilTaskContext` if `ctx` is `nil`.
- Returns `ErrCtxCanceled` if `ctx` is already canceled or expired.
- Returns `ErrPoolClosed` if the pool has been shut down.
- Blocks if the queue is full.

Each task receives a child context derived from the context passed to `Submit`. It is canceled when either the submitted context is done or the pool is shut down with `ShutDownNow`. Canceling one task's context does not affect other tasks or the worker, which moves on to the next task.

### `(*Pool) Wait() error`

Blocks until all tasks submitted so far have completed, then returns the combined task errors using `errors.Join`. It returns `nil` if every task succeeded. The individual errors can be inspected with `errors.Is` / `errors.As`, or by unwrapping the joined error:

```go
if err := pool.Wait(); err != nil {
	if errors.Is(err, context.DeadlineExceeded) {
		// at least one task timed out
	}
}
```

### Shutting down

There are three shutdown methods. All of them are safe to call multiple times and concurrently; only the first call performs the shutdown, and subsequent calls simply wait for workers to finish.

- **`Close()`** — closes the queue and waits for all queued and running tasks to finish, with no timeout. Equivalent to `ShutDown(context.Background())`.
- **`ShutDown(ctx context.Context) error`** — closes the queue and waits for workers to drain all queued tasks, or returns `ctx.Err()` if `ctx` ends first. Already-queued tasks still run. Returns `ErrNilContext` if `ctx` is `nil`.
- **`ShutDownNow(ctx context.Context) error`** — cancels the pool context immediately, then closes the queue. Running tasks see their context canceled; queued tasks that have not started yet are skipped without running. Waits for workers to exit, or returns `ctx.Err()` if the supplied context ends first. Returns `ErrNilContext` if `ctx` is `nil`.

Note: after shutdown begins, workers that finish canceling/skipping tasks still record cancellation errors returned by tasks, so `Wait()` may return a joined error containing `context.Canceled` when `ShutDownNow` interrupts work.

### Errors

All sentinel errors are exported from the `taskflow` package:

| Error | Meaning |
| --- | --- |
| `ErrPoolClosed` | `Submit` called after shutdown started |
| `ErrNilTask` | `Submit` called with a `nil` task |
| `ErrNilTaskContext` | `Submit` called with a `nil` context |
| `ErrCtxCanceled` | `Submit` called with an already-done context |
| `ErrNilContext` | `ShutDown` / `ShutDownNow` called with a `nil` context |
| `ErrTaskFailure` | Convenience error that tasks (or callers) can use |

Errors returned by tasks themselves are returned by `Wait()` as a joined error.

## Behavior notes

- Tasks are executed by at most `workers` goroutines at a time.
- A failing task does not stop the pool or other tasks; its error is recorded and workers continue.
- `Submit` takes the pool lock while enqueueing, so if the queue is full it blocks until a worker frees a slot. If you submit from a goroutine that also needs to call `ShutDownNow` / `Close` to release the pool, avoid blocking indefinitely on a full queue (leave headroom in `queueSize` or submit from a separate goroutine).
- `Wait()` can be called multiple times and always includes all task errors accumulated so far. Once all currently submitted tasks finish, later tasks submitted afterwards are not included in an already-returned `Wait` call; call `Wait()` again after submitting more tasks.
- Shutdown does not stop workers from draining the queue in `Close` / `ShutDown`; use `ShutDownNow` when you need to abort pending work.

## Testing

```bash
go test -race ./...
```

The repository includes unit tests and fuzz tests for pool validation (`go test -fuzz FuzzPoolWorkerSizeValidation`).
