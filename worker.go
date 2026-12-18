package taskflow

import "context"

func (p *Pool) worker() {
	defer p.workerWG.Done()

	for t := range p.taskQueue {
		if p.ctx.Err() != nil {
			p.taskWG.Done()
			continue
		}

		err := func() error {
			taskCtx, cancel := context.WithCancel(t.ctx)
			stop := context.AfterFunc(p.ctx, cancel)

			defer stop()
			defer cancel()

			return t.task(taskCtx)
		}()

		if err != nil {
			p.mu.Lock()
			p.errs = append(p.errs, err)
			p.mu.Unlock()
		}
		p.taskWG.Done()
	}
}
