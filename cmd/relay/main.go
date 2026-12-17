// Command relay publishes committed outbox rows to Kafka.
package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/marisa-raj/meterline/internal/relay"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(log); err != nil && !errors.Is(err, context.Canceled) {
		log.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	dsn := os.Getenv("DATABASE_URL")
	brokers := os.Getenv("KAFKA_BROKERS")
	if dsn == "" || brokers == "" {
		return errors.New("DATABASE_URL and KAFKA_BROKERS are required")
	}
	topic := os.Getenv("KAFKA_TOPIC")
	if topic == "" {
		topic = "usage.events.v1"
	}

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return err
	}
	defer pool.Close()

	pub, err := relay.NewKafkaPublisher(strings.Split(brokers, ","), topic)
	if err != nil {
		return err
	}
	defer pub.Close()

	r := &relay.Relay{
		Pool:           pool,
		Pub:            pub,
		BatchSize:      200,
		Interval:       200 * time.Millisecond,
		PublishTimeout: 10 * time.Second,
		Log:            log,
	}
	log.Info("relay started", "topic", topic)
	return r.Run(ctx)
}
