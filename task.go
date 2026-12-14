package taskflow

import "context"

// // Task represents a unit of work.
type Task func(ctx context.Context) error

type taskEntry struct {
	task Task
	ctx  context.Context
}
