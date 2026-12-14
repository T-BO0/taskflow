package taskflow

import "errors"

var ErrPoolClosed = errors.New("taskflow: pool is closed")
var ErrNilTask = errors.New("taskflow: task is nil")
var errTaskFailure = errors.New("failed task")
