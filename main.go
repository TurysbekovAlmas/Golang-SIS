package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"sis_cp1/task"
)

func main() {
	repo := task.NewInMemoryRepository()
	processor := task.NewTextAnalyzer()
	svc := task.NewServiceWithConfig(repo, processor, task.DefaultWorkerCount, task.DefaultQueueCapacity)

	if err := svc.StartWorkers(); err != nil {
		log.Fatalf("failed to start worker pool: %v", err)
	}

	mux := http.NewServeMux()
	handler := task.NewHTTPHandler(svc)
	handler.RegisterRoutes(mux)

	srv := &http.Server{
		Addr:         ":8080",
		Handler:      mux,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
	}

	stopCh := make(chan os.Signal, 1)
	signal.Notify(stopCh, os.Interrupt, syscall.SIGTERM)

	go func() {
		log.Printf("HTTP server listening on %s", srv.Addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("HTTP server error: %v", err)
		}
	}()

	<-stopCh
	log.Println("Shutdown signal received, stopping gracefully...")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("HTTP server shutdown error: %v", err)
	}

	if err := svc.ShutdownWithContext(shutdownCtx); err != nil {
		log.Printf("Worker pool shutdown timed out: %v", err)
	} else {
		log.Println("All accepted tasks finished, worker pool stopped cleanly")
	}
}