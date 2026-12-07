package task

import "errors"

var (
	ErrTaskNotFound       = errors.New("task not found")
	ErrInvalidInput       = errors.New("task input is invalid: text cannot be empty or whitespace-only")
	ErrInvalidStateChange = errors.New("invalid task state transition")
	ErrAlreadyCompleted   = errors.New("task is already completed")
	ErrQueueFull          = errors.New("task queue is full")
	ErrPoolStopped        = errors.New("worker pool is stopped")
	ErrPoolNotStarted     = errors.New("worker pool is not started")
	ErrInvalidPoolConfig  = errors.New("worker count and queue capacity must be greater than zero")
	ErrTaskTimeout        = errors.New("task processing timed out")
	ErrTaskCanceled       = errors.New("task processing was canceled")
)

type TaskState string

const (
	StatePending    TaskState = "Pending"
	StateQueued     TaskState = "Queued"
	StateProcessing TaskState = "Processing"
	StateCompleted  TaskState = "Completed"
	StateFailed     TaskState = "Failed"
	StateCanceled   TaskState = "Canceled"
)

type TaskInput struct {
	Text string `json:"text"`
}

type TaskResult struct {
	WordCount      int `json:"words"`
	CharacterCount int `json:"characters"`
	RuneCount      int `json:"runes"`
	LineCount      int `json:"lines"`
}

type Task struct {
	ID     string      `json:"id"`
	Input  TaskInput   `json:"input"`
	State  TaskState   `json:"status"`
	Result *TaskResult `json:"result,omitempty"`
	Error  string      `json:"error,omitempty"`
}

func NewTask(id string, input TaskInput) *Task {
	return &Task{
		ID:    id,
		Input: input,
		State: StatePending,
	}
}

func (t *Task) Clone() *Task {
	if t == nil {
		return nil
	}
	cp := *t
	if t.Result != nil {
		resCopy := *t.Result
		cp.Result = &resCopy
	}
	return &cp
}