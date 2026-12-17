package relay

import (
	"context"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"
)

// KafkaPublisher publishes to a Kafka-compatible broker (Kafka, Redpanda, Event Hubs).
type KafkaPublisher struct {
	client *kgo.Client
}

// NewKafkaPublisher connects with acks=all and the client's idempotent producer.
func NewKafkaPublisher(brokers []string, topic string) (*KafkaPublisher, error) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.DefaultProduceTopic(topic),
		kgo.RequiredAcks(kgo.AllISRAcks()),
	)
	if err != nil {
		return nil, fmt.Errorf("kafka client: %w", err)
	}
	return &KafkaPublisher{client: cl}, nil
}

func (p *KafkaPublisher) Publish(ctx context.Context, msgs []Message) error {
	recs := make([]*kgo.Record, len(msgs))
	for i, m := range msgs {
		recs[i] = &kgo.Record{Key: []byte(m.Key), Value: m.Value}
	}
	return p.client.ProduceSync(ctx, recs...).FirstErr()
}

// Close flushes and closes the client.
func (p *KafkaPublisher) Close() { p.client.Close() }
