package taskflow

import (
	"fmt"
	"sync"
)

type Pool struct {
	workerWG  sync.WaitGroup
	taskWG    sync.WaitGroup
	mu        sync.Mutex
	taskQueue chan Task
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
		taskQueue: make(chan Task, queueSize),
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

func (p *Pool) worker() {
	defer p.workerWG.Done()

	for task := range p.taskQueue {
		task() //TODO need to handle error !!!
		p.taskWG.Done()
	}
}

func (p *Pool) Submit(task Task) error {
	if task == nil {
		return ErrNilTask
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return ErrPoolClosed
	}

	p.taskWG.Add(1)
	p.taskQueue <- task

	return nil
}

func (p *Pool) Wait() {
	p.taskWG.Wait()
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
