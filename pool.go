package taskflow

import (
	"context"
	"sync"
)

type Pool struct {
	wg        sync.WaitGroup
	taskQueue chan Task
	workers   int32
}

func NewPool(workers, queueSize int32) *Pool {

	pool := &Pool{
		taskQueue: make(chan Task, queueSize),
		workers:   workers,
	}

	pool.start()

	return pool
}

func (p *Pool) start() {
	for _ = range p.workers {
		go p.worker()
	}
}

func (p *Pool) worker() {
	defer p.wg.Done()
	for task := range p.taskQueue {
		_ = task(context.Background())
	}
}
