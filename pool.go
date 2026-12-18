package taskflow

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

type Pool struct {
	errs        []error
	workerWG    sync.WaitGroup
	taskWG      sync.WaitGroup
	ctx         context.Context
	cancel      context.CancelFunc
	mu          sync.Mutex
	taskQueue   chan taskEntry
	shutdwnChan chan struct{}
	closed      bool
}

func NewPool(workers, queueSize int) (*Pool, error) {

	if workers <= 0 {
		return nil, fmt.Errorf("taskflow: workers must be greater than zero")
	}

	if queueSize < 0 {
		return nil, fmt.Errorf("taskflow: queue size cannot be negative")
	}

	ctx, cancel := context.WithCancel(context.Background())

	p := &Pool{
		taskQueue:   make(chan taskEntry, queueSize),
		shutdwnChan: make(chan struct{}),
		ctx:         ctx,
		cancel:      cancel,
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

// closes task queu and lets workers drain, waiting indefinitely
func (p *Pool) Close() {
	_ = p.ShutDown(context.Background())
}

// closes task queu and lets workers drain or canceled by the context
func (p *Pool) ShutDown(ctx context.Context) error {
	p.mu.Lock()
	if !p.closed {
		p.closed = true
		close(p.taskQueue)

		go func() {
			p.workerWG.Wait()
			close(p.shutdwnChan)
		}()
	}
	p.mu.Unlock()

	if ctx == nil {
		return ErrNilContext
	}
	select {
	case <-p.shutdwnChan:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *Pool) ShutDownNow(ctx context.Context) error {
	if ctx == nil {
		return ErrNilContext
	}

	p.mu.Lock()
	if !p.closed {
		p.closed = true
		p.cancel()
		close(p.taskQueue)

		go func() {
			p.workerWG.Wait()
			close(p.shutdwnChan)
		}()
	}
	p.mu.Unlock()

	select {
	case <-p.shutdwnChan:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
