package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"time"

	httpapi "github.com/thiruvishagan10/forgequeue/internal/http-api"
	"github.com/thiruvishagan10/forgequeue/internal/jobs"
	"github.com/thiruvishagan10/forgequeue/internal/queue"
	"github.com/thiruvishagan10/forgequeue/internal/worker"
)

func main() {
	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
	)
	defer stop()

	store := jobs.NewStore()
	q := queue.New()

	api := httpapi.NewServerWithDependencies(
		store,
		q,
	)

	pool := worker.NewPool(
		q,
		store,
		3,
		worker.Execute,
	)

	workerCtx, cancelWorkers := context.WithCancel(
		context.Background(),
	)
	defer cancelWorkers()

	pool.Start(workerCtx)

	server := &http.Server{
		Addr:              ":8080",
		Handler:           api.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	serverErrors := make(chan error, 1)

	go func() {
		log.Printf("ForgeQueue API running on %v", server.Addr)
		serverErrors <- server.ListenAndServe()
	}()

	select {
	case <-ctx.Done():
		log.Println("Shutdown requested")

	case err := <-serverErrors:
		if !errors.Is(err, http.ErrServerClosed) {
			log.Printf("Server error: %v", err)
		}
	}

	shutdownCtx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Printf("HTTP shutdown error: %v", err)
		server.Close()
	}

	cancelWorkers()
	pool.Wait()

	log.Printf("ForgeQueue Stopped")
}
