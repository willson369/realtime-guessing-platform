package mq

import (
	"context"
	"time"

	"github.com/segmentio/kafka-go"
)

// KafkaProducer is the production writer: P2 RequiredAcks=all, retries for dropped ACKs (P3).
// Kafka-level idempotence is completed by C2 (betId/danmakuId SETNX) per SLA L1.
type KafkaProducer struct {
	w *kafka.Writer
}

func NewKafkaProducer(brokers []string, topic string) *KafkaProducer {
	return &KafkaProducer{
		w: &kafka.Writer{
			Addr:                   kafka.TCP(brokers...),
			Topic:                  topic,
			Balancer:               &kafka.Hash{},
			RequiredAcks:           kafka.RequireAll,
			MaxAttempts:            10,
			Async:                  false,
			BatchTimeout:           5 * time.Millisecond,
			AllowAutoTopicCreation: true,
		},
	}
}

func (p *KafkaProducer) Send(ctx context.Context, msg Message) error {
	headers := make([]kafka.Header, 0, len(msg.Headers))
	for k, v := range msg.Headers {
		headers = append(headers, kafka.Header{Key: k, Value: []byte(v)})
	}
	return p.w.WriteMessages(ctx, kafka.Message{
		Key:     []byte(msg.Key),
		Value:   msg.Payload,
		Headers: headers,
	})
}

func (p *KafkaProducer) Close() error { return p.w.Close() }

// KafkaConsumer is C1: FetchMessage then CommitMessages only after handler (or DLQ) success.
type KafkaConsumer struct {
	r        *kafka.Reader
	handler  Handler
	idem     IdempotencyStore
	dlq      Producer
	srcTopic string
	maxRetry int
}

func NewKafkaConsumer(brokers []string, topic, group string, handler Handler, idem IdempotencyStore, dlq Producer) *KafkaConsumer {
	return &KafkaConsumer{
		r: kafka.NewReader(kafka.ReaderConfig{
			Brokers:        brokers,
			Topic:          topic,
			GroupID:        group,
			StartOffset:    kafka.FirstOffset,
			CommitInterval: 0,
			MinBytes:       1,
			MaxBytes:       10e6,
		}),
		handler:  handler,
		idem:     idem,
		dlq:      dlq,
		srcTopic: topic,
		maxRetry: 2,
	}
}

func (c *KafkaConsumer) Run(ctx context.Context) error {
	for {
		kmsg, err := c.r.FetchMessage(ctx)
		if err != nil {
			return err
		}
		msg := Message{
			Topic:   c.srcTopic,
			Key:     string(kmsg.Key),
			Payload: kmsg.Value,
			Offset:  kmsg.Offset,
			Headers: map[string]string{},
		}
		for _, h := range kmsg.Headers {
			msg.Headers[h.Key] = string(h.Value)
		}

		dup, err := c.idem.Seen(ctx, c.srcTopic, msg.Key)
		if err != nil {
			return err
		}
		if dup {
			if err := c.r.CommitMessages(ctx, kmsg); err != nil {
				return err
			}
			continue
		}

		var handleErr error
		for i := 0; i <= c.maxRetry; i++ {
			handleErr = c.handler(ctx, msg)
			if handleErr == nil {
				break
			}
			msg.Attempts = i + 1
		}
		if handleErr != nil {
			msg.LastError = handleErr.Error()
			msg.Headers["src-topic"] = c.srcTopic
			msg.Headers["src-key"] = msg.Key
			dlqMsg := msg
			dlqMsg.Topic = TopicDLQ
			if c.dlq != nil {
				if err := c.dlq.Send(ctx, dlqMsg); err != nil {
					return err
				}
			}
			if err := c.r.CommitMessages(ctx, kmsg); err != nil {
				return err
			}
			continue
		}
		if err := c.idem.Remember(ctx, c.srcTopic, msg.Key); err != nil {
			return err
		}
		if err := c.r.CommitMessages(ctx, kmsg); err != nil {
			return err
		}
	}
}

func (c *KafkaConsumer) Close() error { return c.r.Close() }
