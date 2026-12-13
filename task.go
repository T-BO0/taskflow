package taskflow

import "context"

// // Task represents a unit of work.
type Task func(ctx context.Context) error
