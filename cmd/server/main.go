package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ezhigval/go-toolkit/httputil"
	"github.com/ezhigval/go-toolkit/logger"
	tkmw "github.com/ezhigval/go-toolkit/middleware"
	tkpgx "github.com/ezhigval/go-toolkit/pgx"
	tkredis "github.com/ezhigval/go-toolkit/redis"
	"github.com/ezhigval/order-service/internal/config"
	"github.com/ezhigval/order-service/internal/handler"
	"github.com/ezhigval/order-service/internal/idempotency"
	"github.com/ezhigval/order-service/internal/kafka"
	"github.com/ezhigval/order-service/internal/outbox"
	"github.com/ezhigval/order-service/internal/repository"
	"github.com/ezhigval/order-service/internal/saga"
	"github.com/ezhigval/order-service/internal/service"
	"github.com/go-chi/chi/v5"
	chimw "github.com/go-chi/chi/v5/middleware"
)

func main() {
	cfg := config.MustLoad()
	log := logger.New(logger.Config{Level: cfg.LogLevel, Format: cfg.LogFormat})
	ctx := context.Background()

	pool, err := tkpgx.NewPool(ctx, tkpgx.Config{URL: cfg.DatabaseURL, MaxConns: 20})
	if err != nil {
		log.Error("postgres failed", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	rdb := tkredis.NewClient(tkredis.Config{
		Addr:     cfg.RedisAddr,
		Password: cfg.RedisPassword,
		DB:       cfg.RedisDB,
	})
	defer func() { _ = tkredis.Close(rdb) }()

	if err := tkpgx.Ping(ctx, pool); err != nil {
		log.Error("postgres ping failed", "error", err)
		os.Exit(1)
	}
	if err := tkredis.Ping(ctx, rdb); err != nil {
		log.Error("redis ping failed", "error", err)
		os.Exit(1)
	}

	products := repository.NewProductRepository(pool)
	orders := repository.NewOrderRepository(pool)
	outboxRepo := repository.NewOutboxRepository(pool)
	idem := idempotency.NewStore(rdb)
	svc := service.NewOrderService(products, orders, idem)
	h := handler.New(svc)

	publisher := kafka.NewPublisher(cfg.KafkaBrokers, cfg.KafkaTopicOrders)
	defer func() { _ = publisher.Close() }()

	workerCtx, workerCancel := context.WithCancel(context.Background())
	defer workerCancel()

	if cfg.EnableWorker {
		relay := outbox.NewRelay(outboxRepo, publisher, cfg.OutboxPollInterval, log)
		go relay.Run(workerCtx)

		consumer := kafka.NewConsumer(cfg.KafkaBrokers, cfg.KafkaTopicOrders, cfg.KafkaConsumerGroup+"-saga")
		defer func() { _ = consumer.Close() }()
		sagaWorker := saga.NewWorker(consumer, publisher, svc, log)
		go sagaWorker.Run(workerCtx)
	}

	r := chi.NewRouter()
	r.Use(tkmw.RequestID, tkmw.RealIP, tkmw.Recoverer(log), tkmw.AccessLog(log))
	r.Use(chimw.Timeout(30 * time.Second))

	r.Get("/health", httputil.HealthHandler(map[string]func() error{
		"postgres": func() error { return tkpgx.Ping(ctx, pool) },
		"redis":    func() error { return tkredis.Ping(ctx, rdb) },
	}))

	r.Route("/api/v1", func(r chi.Router) {
		r.Get("/products", h.ListProducts)
		r.Post("/products", h.CreateProduct)
		r.Post("/orders", h.CreateOrder)
		r.Get("/orders/{id}", h.GetOrder)
	})

	srv := &http.Server{
		Addr:         fmt.Sprintf(":%s", cfg.Port),
		Handler:      r,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 30 * time.Second,
	}

	go func() {
		log.Info("server started", "port", cfg.Port)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("server failed", "error", err)
			os.Exit(1)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	workerCancel()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Error("shutdown failed", "error", err)
	}
	log.Info("server stopped")
}
