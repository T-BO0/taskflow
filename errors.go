package taskflow

import "errors"

var ErrorPoolClosed = errors.New("taskflow: pool is closed \n")
