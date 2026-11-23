package jobs

const (
	StateRunning  = "running"
	StateDone     = "done"
	StateFailed   = "failed"
	StateCanceled = "canceled"
)

// UIState maps a job's state to the dashboard vocabulary; a job waiting for
// a retry counts as running.
func UIState(job *JobRow) string {
	switch job.State {
	case stateCompleted:
		return StateDone
	case stateCancelled:
		return StateCanceled
	case stateDiscarded:
		return StateFailed
	default:
		return StateRunning
	}
}

// LastError is empty until the job is discarded: earlier errors only mean a
// retry is coming.
func LastError(job *JobRow) string {
	if job.State != stateDiscarded || len(job.Errors) == 0 {
		return ""
	}
	return job.Errors[len(job.Errors)-1].Error
}

func CancelRequested(job *JobRow) bool {
	return job.State == stateRunning && job.CancelRequestedAt != nil
}
