package taskflow

func (p *Pool) worker() {
	defer p.workerWG.Done()

	for task := range p.taskQueue {
		err := task()

		if err != nil {
			p.mu.Lock()
			p.errs = append(p.errs, err)
			p.mu.Unlock()
		}

		p.taskWG.Done()
	}
}
