package taskflow

func (p *Pool) worker() {
	defer p.workerWG.Done()

	for t := range p.taskQueue {
		err := t.task(t.ctx)

		if err != nil {
			p.mu.Lock()
			p.errs = append(p.errs, err)
			p.mu.Unlock()
		}

		p.taskWG.Done()
	}
}
