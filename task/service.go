package task

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

const (
	DefaultWorkerCount    = 3
	DefaultQueueCapacity  = 10
	DefaultProcessTimeout = 5 * time.Second
)

type Service struct {
	repo      Repository
	processor TaskProcessor
	idCounter uint64

	stateMu sync.Mutex

	poolMu         sync.Mutex
	queue          chan string
	workerCount    int
	queueCapacity  int
	processTimeout time.Duration
	started        bool
	stopped        bool
	baseCtx        context.Context
	baseCancel     context.CancelFunc
	wg             sync.WaitGroup
}

func NewService(repo Repository, processor TaskProcessor) *Service {
	return NewServiceWithConfig(repo, processor, DefaultWorkerCount, DefaultQueueCapacity)
}

func NewServiceWithConfig(repo Repository, processor TaskProcessor, workers, queueCapacity int) *Service {
	if workers <= 0 {
		workers = DefaultWorkerCount
	}
	if queueCapacity <= 0 {
		queueCapacity = DefaultQueueCapacity
	}
	baseCtx, baseCancel := context.WithCancel(context.Background())
	return &Service{
		repo:           repo,
		processor:      processor,
		workerCount:    workers,
		queueCapacity:  queueCapacity,
		processTimeout: DefaultProcessTimeout,
		baseCtx:        baseCtx,
		baseCancel:     baseCancel,
	}
}

func (s *Service) SetProcessTimeout(d time.Duration) {
	s.poolMu.Lock()
	defer s.poolMu.Unlock()
	if d > 0 {
		s.processTimeout = d
	}
}

func (s *Service) generateID() string {
	id := atomic.AddUint64(&s.idCounter, 1)
	return fmt.Sprintf("TASK-%04d", id)
}

func (s *Service) CreateTask(input TaskInput) (*Task, error) {
	if err := s.processor.Validate(input); err != nil {
		return nil, err
	}

	id := s.generateID()
	t := NewTask(id, input)

	if err := s.repo.Save(t); err != nil {
		return nil, err
	}

	return t, nil
}

func (s *Service) GetTask(id string) (*Task, error) {
	return s.repo.GetByID(id)
}

func (s *Service) StartWorkers() error {
	s.poolMu.Lock()
	defer s.poolMu.Unlock()

	if s.stopped {
		return ErrPoolStopped
	}
	if s.started {
		return nil
	}

	s.queue = make(chan string, s.queueCapacity)
	s.started = true

	for i := 0; i < s.workerCount; i++ {
		s.wg.Add(1)
		go s.workerLoop()
	}

	return nil
}

func (s *Service) workerLoop() {
	defer s.wg.Done()
	for id := range s.queue {
		s.executeTask(id)
	}
}

func (s *Service) SubmitTask(id string) error {
	return s.SubmitTaskWithContext(context.Background(), id)
}

func (s *Service) SubmitTaskWithContext(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.poolMu.Lock()
	if !s.started {
		s.poolMu.Unlock()
		return ErrPoolNotStarted
	}
	if s.stopped {
		s.poolMu.Unlock()
		return ErrPoolStopped
	}

	s.stateMu.Lock()
	t, err := s.repo.GetByID(id)
	if err != nil {
		s.stateMu.Unlock()
		s.poolMu.Unlock()
		return err
	}
	if t.State == StateCompleted {
		s.stateMu.Unlock()
		s.poolMu.Unlock()
		return ErrAlreadyCompleted
	}
	if t.State != StatePending {
		s.stateMu.Unlock()
		s.poolMu.Unlock()
		return ErrInvalidStateChange
	}

	t.State = StateQueued
	_ = s.repo.Save(t)
	s.stateMu.Unlock()

	select {
	case <-ctx.Done():
		s.rollbackToPending(id)
		s.poolMu.Unlock()
		return ctx.Err()
	case s.queue <- id:
		s.poolMu.Unlock()
		return nil
	default:
		s.rollbackToPending(id)
		s.poolMu.Unlock()
		return ErrQueueFull
	}
}

func (s *Service) rollbackToPending(id string) {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	if curr, err := s.repo.GetByID(id); err == nil && curr.State == StateQueued {
		curr.State = StatePending
		_ = s.repo.Save(curr)
	}
}

func (s *Service) CreateAndSubmitTask(input TaskInput) (*Task, error) {
	return s.CreateAndSubmitTaskWithContext(context.Background(), input)
}

func (s *Service) CreateAndSubmitTaskWithContext(ctx context.Context, input TaskInput) (*Task, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	t, err := s.CreateTask(input)
	if err != nil {
		return nil, err
	}
	if err := s.SubmitTaskWithContext(ctx, t.ID); err != nil {
		return t, err
	}
	return s.GetTask(t.ID)
}

func (s *Service) Shutdown() {
	_ = s.ShutdownWithContext(context.Background())
}

func (s *Service) ShutdownWithContext(ctx context.Context) error {
	s.poolMu.Lock()
	if !s.started {
		s.poolMu.Unlock()
		return nil
	}
	if !s.stopped {
		s.stopped = true
		close(s.queue)
	}
	s.poolMu.Unlock()

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		s.baseCancel()
		return nil
	case <-ctx.Done():
		s.baseCancel()
		<-done
		return ctx.Err()
	}
}

func (s *Service) executeTask(id string) {
	s.stateMu.Lock()
	t, err := s.repo.GetByID(id)
	if err != nil {
		s.stateMu.Unlock()
		return
	}
	if t.State != StateQueued && t.State != StatePending {
		s.stateMu.Unlock()
		return
	}
	t.State = StateProcessing
	_ = s.repo.Save(t)
	input := t.Input
	s.stateMu.Unlock()

	s.poolMu.Lock()
	timeout := s.processTimeout
	parentCtx := s.baseCtx
	s.poolMu.Unlock()

	taskCtx, cancel := context.WithTimeout(parentCtx, timeout)
	defer cancel()

	res, procErr := s.processor.ProcessWithContext(taskCtx, input)

	s.stateMu.Lock()
	curr, err := s.repo.GetByID(id)
	if err != nil {
		s.stateMu.Unlock()
		return
	}
	if procErr != nil {
		if errors.Is(procErr, context.DeadlineExceeded) {
			curr.State = StateFailed
			curr.Error = ErrTaskTimeout.Error()
		} else if errors.Is(procErr, context.Canceled) {
			curr.State = StateCanceled
			curr.Error = ErrTaskCanceled.Error()
		} else {
			curr.State = StateFailed
			curr.Error = procErr.Error()
		}
		_ = s.repo.Save(curr)
		s.stateMu.Unlock()
		return
	}

	curr.Result = &res
	curr.State = StateCompleted
	_ = s.repo.Save(curr)
	s.stateMu.Unlock()
}

func (s *Service) ProcessTask(id string) (*Task, error) {
	s.stateMu.Lock()
	t, err := s.repo.GetByID(id)
	if err != nil {
		s.stateMu.Unlock()
		return nil, err
	}

	if t.State == StateCompleted {
		s.stateMu.Unlock()
		return nil, ErrAlreadyCompleted
	}
	if t.State != StatePending {
		s.stateMu.Unlock()
		return nil, ErrInvalidStateChange
	}

	t.State = StateProcessing
	_ = s.repo.Save(t)
	input := t.Input
	s.stateMu.Unlock()

	res, err := s.processor.Process(input)

	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	curr, getErr := s.repo.GetByID(id)
	if getErr != nil {
		return nil, getErr
	}
	if err != nil {
		curr.State = StateFailed
		curr.Error = err.Error()
		_ = s.repo.Save(curr)
		return nil, err
	}

	curr.Result = &res
	curr.State = StateCompleted
	_ = s.repo.Save(curr)

	return curr, nil
}