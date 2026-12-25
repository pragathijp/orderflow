package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/pragathijp/orderflow/internal/domain"
	"github.com/pragathijp/orderflow/internal/eventcontract"
	"github.com/twmb/franz-go/pkg/kgo"
)

type Publisher interface {
	Publish(context.Context, string, string, []byte) error
	Close()
}

type Producer struct {
	client  *kgo.Client
	timeout time.Duration
}

func NewProducer(brokers []string, timeout time.Duration) (*Producer, error) {
	if len(brokers) == 0 || timeout <= 0 {
		return nil, errors.New("Kafka brokers and positive publish timeout are required")
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RequiredAcks(kgo.AllISRAcks()), kgo.RecordDeliveryTimeout(timeout), kgo.MaxBufferedRecords(1000), kgo.MaxBufferedBytes(16<<20))
	if err != nil {
		return nil, fmt.Errorf("create Kafka producer: %w", err)
	}
	return &Producer{client: client, timeout: timeout}, nil
}

func (p *Producer) Publish(ctx context.Context, topic, key string, value []byte) error {
	if topic == "" || key == "" || len(value) == 0 {
		return errors.New("Kafka topic, key, and value are required")
	}
	bounded, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	result := p.client.ProduceSync(bounded, &kgo.Record{Topic: topic, Key: []byte(key), Value: value})
	if err := result.FirstErr(); err != nil {
		return fmt.Errorf("publish Kafka record: %w", err)
	}
	return nil
}

func (p *Producer) Close() {
	if p != nil && p.client != nil {
		p.client.Close()
	}
}

type Record struct {
	Topic      string
	Key, Value []byte
	Offset     int64
	Partition  int32
}
type InboxReceiver interface {
	Receive(context.Context, string, []byte) (duplicate bool, err error)
}
type QuarantineWriter interface {
	Store(context.Context, string, string, int32, int64, []byte, []byte, string, string) (duplicate bool, err error)
}
type OffsetCommitter interface {
	Commit(context.Context, Record) error
}

// Handle persists an inbox record before committing the broker offset.
func Handle(ctx context.Context, consumer string, record Record, inbox InboxReceiver, committer OffsetCommitter, quarantine ...QuarantineWriter) error {
	if inbox == nil || committer == nil {
		return errors.New("inbox and offset committer are required")
	}
	if len(quarantine) > 1 {
		return errors.New("at most one quarantine writer may be supplied")
	}
	var quarantineWriter QuarantineWriter
	if len(quarantine) == 1 {
		quarantineWriter = quarantine[0]
	}
	var envelopeType struct {
		Type string `json:"type"`
	}
	if json.Unmarshal(record.Value, &envelopeType) == nil && envelopeType.Type != "" &&
		!supportedInboxEvent(envelopeType.Type) {
		return quarantineAndCommit(ctx, consumer, record, "unsupported_event_type", "event type is not supported by this consumer", quarantineWriter, committer)
	}
	event, err := eventcontract.Unmarshal(record.Value)
	if err != nil {
		return quarantineAndCommit(ctx, consumer, record, "malformed_event", "event envelope failed validation", quarantineWriter, committer)
	}
	if string(record.Key) != event.Aggregate.ID {
		return quarantineAndCommit(ctx, consumer, record, "kafka_key_mismatch", "Kafka key does not match aggregate id", quarantineWriter, committer)
	}
	if validator, ok := inbox.(EventTypeValidator); ok && !validator.AcceptEventType(event.Type) {
		return quarantineAndCommit(ctx, consumer, record, "unsupported_event_type", "event type is not supported by this consumer", quarantineWriter, committer)
	}
	if !supportedInboxEvent(event.Type) {
		return quarantineAndCommit(ctx, consumer, record, "unsupported_event_type", "event type is not supported by this consumer", quarantineWriter, committer)
	}
	if _, err := inbox.Receive(ctx, consumer, record.Value); err != nil {
		var conflict InboxConflict
		if errors.As(err, &conflict) && conflict.InboxConflict() {
			return quarantineAndCommit(ctx, consumer, record, "inbox_event_id_conflict", "event id was already received with different bytes", quarantineWriter, committer)
		}
		return err
	}
	return committer.Commit(ctx, record)
}

type InboxConflict interface {
	error
	InboxConflict() bool
}

type EventTypeValidator interface {
	AcceptEventType(string) bool
}

func quarantineAndCommit(ctx context.Context, consumer string, record Record, reasonCode, reasonDetail string, quarantine QuarantineWriter, committer OffsetCommitter) error {
	if quarantine == nil {
		return errors.New("quarantine writer is required to acknowledge malformed or unsupported Kafka records")
	}
	if _, err := quarantine.Store(ctx, consumer, record.Topic, record.Partition, record.Offset, record.Key, record.Value, reasonCode, reasonDetail); err != nil {
		return fmt.Errorf("persist Kafka quarantine record at %s/%d/%d: %w", record.Topic, record.Partition, record.Offset, err)
	}
	if err := committer.Commit(ctx, record); err != nil {
		return fmt.Errorf("commit quarantined Kafka record at %s/%d/%d: %w", record.Topic, record.Partition, record.Offset, err)
	}
	return nil
}

func supportedInboxEvent(eventType string) bool {
	switch eventType {
	case "order.created", domain.EventPricingCompleted, domain.EventPricingFailed:
		return true
	default:
		return false
	}
}

type Consumer struct {
	client        *kgo.Client
	group, topic  string
	pollRecords   int
	commitTimeout time.Duration
}

func NewConsumer(brokers []string, topic, group string, pollRecords int) (*Consumer, error) {
	if len(brokers) == 0 || topic == "" || group == "" || pollRecords != 1 {
		return nil, errors.New("brokers, topic, group and single-record polling are required")
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumerGroup(group), kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.FetchMaxBytes(8<<20), kgo.FetchMaxPartitionBytes(2<<20), kgo.MaxConcurrentFetches(1), kgo.DisableAutoCommit())
	if err != nil {
		return nil, fmt.Errorf("create Kafka consumer: %w", err)
	}
	return &Consumer{client: client, group: group, topic: topic, pollRecords: pollRecords, commitTimeout: 5 * time.Second}, nil
}

func (c *Consumer) Run(ctx context.Context, receiver InboxReceiver, quarantine ...QuarantineWriter) error {
	for ctx.Err() == nil {
		if _, err := c.RunOnce(ctx, receiver, quarantine...); err != nil {
			return err
		}
	}
	return nil
}

// RunOnce receives at most one record and returns only after its offset commit succeeds.
func (c *Consumer) RunOnce(ctx context.Context, receiver InboxReceiver, quarantine ...QuarantineWriter) (bool, error) {
	if receiver == nil {
		return false, errors.New("inbox receiver is required")
	}
	fetches := c.client.PollRecords(ctx, c.pollRecords)
	if ctx.Err() != nil {
		return false, nil
	}
	if errs := fetches.Errors(); len(errs) > 0 {
		return false, fmt.Errorf("Kafka fetch error: %v", errs[0])
	}
	records := fetches.Records()
	if len(records) == 0 {
		return false, nil
	}
	record := records[0]
	wrapped := Record{Topic: record.Topic, Key: record.Key, Value: record.Value, Offset: record.Offset, Partition: record.Partition}
	if err := Handle(ctx, c.group, wrapped, receiver, recordCommitter{client: c.client, record: record, timeout: c.commitTimeout}, quarantine...); err != nil {
		return false, fmt.Errorf("receive Kafka event at %s/%d/%d: %w", record.Topic, record.Partition, record.Offset, err)
	}
	return true, nil
}

type recordCommitter struct {
	client  *kgo.Client
	record  *kgo.Record
	timeout time.Duration
}

func (c recordCommitter) Commit(ctx context.Context, _ Record) error {
	bounded, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	return c.client.CommitRecords(bounded, c.record)
}
func (c *Consumer) Close() {
	if c != nil && c.client != nil {
		c.client.Close()
	}
}
