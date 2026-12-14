package taskflow

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

type Pool struct {
	errs      []error
	workerWG  sync.WaitGroup
	taskWG    sync.WaitGroup
	mu        sync.Mutex
	taskQueue chan taskEntry
	closed    bool
}

func NewPool(workers, queueSize int) (*Pool, error) {

	if workers <= 0 {
		return nil, fmt.Errorf("taskflow: workers must be greater than zero")
	}

	if queueSize < 0 {
		return nil, fmt.Errorf("taskflow: queue size cannot be negative")
	}

	p := &Pool{
		taskQueue: make(chan taskEntry, queueSize),
	}

	p.start(workers)

	return p, nil
}

func (p *Pool) start(workers int) {
	p.workerWG.Add(workers)

	for i := 0; i < workers; i++ {
		go p.worker()
	}
}

func (p *Pool) Submit(ctx context.Context, task Task) error {
	if task == nil {
		return ErrNilTask
	}

	if ctx == nil {
		return ErrNilTaskContext
	}

	if ctx.Err() != nil {
		return ErrCtxCanceled
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return ErrPoolClosed
	}

	p.taskWG.Add(1)
	p.taskQueue <- taskEntry{
		task: task,
		ctx:  ctx,
	}

	return nil
}

func (p *Pool) Wait() error {
	p.taskWG.Wait()

	p.mu.Lock()
	defer p.mu.Unlock()
	return errors.Join(p.errs...)
}

func (p *Pool) Close() {
	p.mu.Lock()

	if p.closed {
		p.mu.Unlock()
	}

	p.closed = true
	close(p.taskQueue)

	p.mu.Unlock()
	p.workerWG.Wait()
}
