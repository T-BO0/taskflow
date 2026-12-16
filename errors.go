package taskflow

import "errors"

var ErrPoolClosed = errors.New("taskflow: pool is closed")
var ErrNilTask = errors.New("taskflow: task is nil")
var ErrTaskFailure = errors.New("taskflow: failed task")
var ErrNilTaskContext = errors.New("taskflow: task context is nil")
var ErrNilContext = errors.New("taskflow: context is nil")
var ErrCtxCanceled = errors.New("taskflow: context canceled")
