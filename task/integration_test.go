package task

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

type contextAwareProcessor struct {
	delegate *TextAnalyzer
	delay    time.Duration
	onStart  func()
	release  <-chan struct{}
}

func (p *contextAwareProcessor) Validate(input TaskInput) error {
	return p.delegate.Validate(input)
}

func (p *contextAwareProcessor) Process(input TaskInput) (TaskResult, error) {
	return p.ProcessWithContext(context.Background(), input)
}

func (p *contextAwareProcessor) ProcessWithContext(ctx context.Context, input TaskInput) (TaskResult, error) {
	if p.onStart != nil {
		p.onStart()
	}
	if p.release != nil {
		select {
		case <-p.release:
		case <-ctx.Done():
			return TaskResult{}, ctx.Err()
		}
	}
	if p.delay > 0 {
		select {
		case <-time.After(p.delay):
		case <-ctx.Done():
			return TaskResult{}, ctx.Err()
		}
	}
	return p.delegate.ProcessWithContext(ctx, input)
}

func setupTestHTTPServer(svc *Service) *httptest.Server {
	mux := http.NewServeMux()
	NewHTTPHandler(svc).RegisterRoutes(mux)
	return httptest.NewServer(mux)
}

func TestHTTP_CreateAndRetrieveTask(t *testing.T) {
	svc := NewService(NewInMemoryRepository(), NewTextAnalyzer())
	_ = svc.StartWorkers()
	defer svc.Shutdown()

	srv := setupTestHTTPServer(svc)
	defer srv.Close()

	// 1. POST /tasks
	body := bytes.NewBufferString(`{"text": "Hello HTTP World\nSecond line"}`)
	resp, err := http.Post(srv.URL+"/tasks", "application/json", body)
	if err != nil {
		t.Fatalf("POST /tasks failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("expected status 202 Accepted, got %d", resp.StatusCode)
	}

	var created createTaskResponse
	if err := json.NewDecoder(resp.Body).Decode(&created); err != nil {
		t.Fatalf("decode response failed: %v", err)
	}
	if created.ID == "" {
		t.Fatalf("expected non-empty task ID")
	}

	svc.Shutdown()

	// 2. GET /tasks/{id}
	getResp, err := http.Get(srv.URL + "/tasks/" + created.ID)
	if err != nil {
		t.Fatalf("GET /tasks/{id} failed: %v", err)
	}
	defer getResp.Body.Close()

	if getResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", getResp.StatusCode)
	}

	var fetched Task
	if err := json.NewDecoder(getResp.Body).Decode(&fetched); err != nil {
		t.Fatalf("decode fetched task failed: %v", err)
	}
	if fetched.State != StateCompleted || fetched.Result == nil {
		t.Fatalf("expected Completed task with result, got %+v", fetched)
	}
	if fetched.Result.WordCount != 5 || fetched.Result.LineCount != 2 {
		t.Errorf("unexpected result metrics: %+v", fetched.Result)
	}
}

func TestHTTP_ValidationAndErrors(t *testing.T) {
	svc := NewService(NewInMemoryRepository(), NewTextAnalyzer())
	_ = svc.StartWorkers()
	defer svc.Shutdown()

	srv := setupTestHTTPServer(svc)
	defer srv.Close()

	// Malformed JSON
	resp1, _ := http.Post(srv.URL+"/tasks", "application/json", bytes.NewBufferString(`{"text": `))
	resp1.Body.Close()
	if resp1.StatusCode != http.StatusBadRequest {
		t.Errorf("malformed JSON: want 400, got %d", resp1.StatusCode)
	}

	// Empty text validation error
	resp2, _ := http.Post(srv.URL+"/tasks", "application/json", bytes.NewBufferString(`{"text": "   "}`))
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusBadRequest {
		t.Errorf("empty text: want 400, got %d", resp2.StatusCode)
	}

	// Nonexistent task
	resp3, _ := http.Get(srv.URL + "/tasks/TASK-9999")
	resp3.Body.Close()
	if resp3.StatusCode != http.StatusNotFound {
		t.Errorf("nonexistent task: want 404, got %d", resp3.StatusCode)
	}
}

func TestHTTP_ConcurrentRequestsAndQueueFull(t *testing.T) {
	startedCh := make(chan struct{}, 1)
	releaseCh := make(chan struct{})
	proc := &contextAwareProcessor{
		delegate: NewTextAnalyzer(),
		onStart: func() {
			select {
			case startedCh <- struct{}{}:
			default:
			}
		},
		release: releaseCh,
	}

	svc := NewServiceWithConfig(NewInMemoryRepository(), proc, 1, 2)
	_ = svc.StartWorkers()
	defer func() {
		close(releaseCh)
		svc.Shutdown()
	}()

	srv := setupTestHTTPServer(svc)
	defer srv.Close()

	// Запускаем первую задачу, чтобы занять воркера
	r1, _ := http.Post(srv.URL+"/tasks", "application/json", bytes.NewBufferString(`{"text":"first"}`))
	r1.Body.Close()
	<-startedCh

	var wg sync.WaitGroup
	codes := make(chan int, 5)
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			payload := fmt.Sprintf(`{"text":"concurrent %d"}`, idx)
			resp, err := http.Post(srv.URL+"/tasks", "application/json", bytes.NewBufferString(payload))
			if err != nil {
				return
			}
			defer resp.Body.Close()
			codes <- resp.StatusCode
		}(i)
	}
	wg.Wait()
	close(codes)

	accepted, rejected := 0, 0
	for c := range codes {
		if c == http.StatusAccepted {
			accepted++
		} else if c == http.StatusTooManyRequests {
			rejected++
		}
	}

	if accepted != 2 || rejected != 3 {
		t.Errorf("expected 2 accepted and 3 rejected (429), got accepted=%d rejected=%d", accepted, rejected)
	}
}

func TestHTTP_RequestContextDoesNotCancelBackgroundTask(t *testing.T) {
	releaseCh := make(chan struct{})
	proc := &contextAwareProcessor{
		delegate: NewTextAnalyzer(),
		release:  releaseCh,
	}

	svc := NewServiceWithConfig(NewInMemoryRepository(), proc, 2, 5)
	_ = svc.StartWorkers()
	defer svc.Shutdown()

	mux := http.NewServeMux()
	NewHTTPHandler(svc).RegisterRoutes(mux)

	reqCtx, cancelReq := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodPost, "/tasks", bytes.NewBufferString(`{"text":"survives client cancel"}`)).WithContext(reqCtx)
	rec := httptest.NewRecorder()

	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d", rec.Code)
	}

	var created createTaskResponse
	_ = json.NewDecoder(rec.Body).Decode(&created)

	cancelReq()

	close(releaseCh)
	svc.Shutdown()

	got, err := svc.GetTask(created.ID)
	if err != nil || got.State != StateCompleted {
		t.Fatalf("expected background task to complete despite HTTP request cancellation, got %+v", got)
	}
}

func TestContext_SubmissionCancellationAndProcessingTimeout(t *testing.T) {
	// 1. Проверка отмены на этапе SubmitTaskWithContext
	svc1 := NewService(NewInMemoryRepository(), NewTextAnalyzer())
	_ = svc1.StartWorkers()
	defer svc1.Shutdown()

	t1, _ := svc1.CreateTask(TaskInput{Text: "Cancel before submit"})
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	err := svc1.SubmitTaskWithContext(canceledCtx, t1.ID)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("expected context.Canceled, got %v", err)
	}
	got1, _ := svc1.GetTask(t1.ID)
	if got1.State != StatePending {
		t.Errorf("expected task to remain Pending on canceled submit, got %s", got1.State)
	}

	slowProc := &contextAwareProcessor{
		delegate: NewTextAnalyzer(),
		delay:    200 * time.Millisecond,
	}
	svc2 := NewServiceWithConfig(NewInMemoryRepository(), slowProc, 1, 5)
	svc2.SetProcessTimeout(30 * time.Millisecond)
	_ = svc2.StartWorkers()

	t2, _ := svc2.CreateAndSubmitTask(TaskInput{Text: "Slow task"})
	svc2.Shutdown()

	got2, _ := svc2.GetTask(t2.ID)
	if got2.State != StateFailed || got2.Error != ErrTaskTimeout.Error() {
		t.Errorf("expected Failed with timeout error, got state=%s err=%s", got2.State, got2.Error)
	}
}

func TestGracefulShutdown_WithTimeoutAndRejectionAfterStop(t *testing.T) {
	releaseCh := make(chan struct{})
	proc := &contextAwareProcessor{
		delegate: NewTextAnalyzer(),
		release:  releaseCh,
	}

	svc := NewServiceWithConfig(NewInMemoryRepository(), proc, 1, 5)
	_ = svc.StartWorkers()

	srv := setupTestHTTPServer(svc)
	defer srv.Close()

	t1, _ := svc.CreateAndSubmitTask(TaskInput{Text: "Blocked during shutdown"})

	shortCtx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()

	err := svc.ShutdownWithContext(shortCtx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("expected DeadlineExceeded on shutdown timeout, got %v", err)
	}

	got1, _ := svc.GetTask(t1.ID)
	if got1.State != StateCanceled {
		t.Errorf("expected task to be Canceled after shutdown deadline, got %s", got1.State)
	}

	resp, httpErr := http.Post(srv.URL+"/tasks", "application/json", bytes.NewBufferString(`{"text":"after stop"}`))
	if httpErr != nil {
		t.Fatalf("HTTP request failed: %v", httpErr)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("expected 503 Service Unavailable after shutdown, got %d", resp.StatusCode)
	}
}