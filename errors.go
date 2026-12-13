package taskflow

import "errors"

var ErrorPoolClosed = errors.New("taskflow: pool is closed \n")
var ErrorNilTask = errors.New("taskflow: task is nil \n")
