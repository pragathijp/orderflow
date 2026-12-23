package kafka

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
)

type receiveFn func(context.Context, string, []byte) (bool, error)

func (f receiveFn) Receive(ctx context.Context, name string, raw []byte) (bool, error) {
	return f(ctx, name, raw)
}

type commitFn func(context.Context, Record) error

func (f commitFn) Commit(ctx context.Context, r Record) error { return f(ctx, r) }

type quarantineFn func(context.Context, string, string, int32, int64, []byte, []byte, string, string) (bool, error)

func (f quarantineFn) Store(ctx context.Context, consumer, topic string, partition int32, offset int64, key, payload []byte, reason, detail string) (bool, error) {
	return f(ctx, consumer, topic, partition, offset, key, payload, reason, detail)
}

type conflictingInboxError struct{}

func (conflictingInboxError) Error() string       { return "conflict" }
func (conflictingInboxError) InboxConflict() bool { return true }

const sampleRecord = `{"id":"163fc09c-a65d-4eeb-a333-6835bc00abcb","type":"order.created","schema_version":1,"occurred_at":"2026-01-02T03:04:05Z","correlation_id":"4328cd35-caa2-4bc1-8b57-065e4c75c9d8","causation_id":null,"aggregate":{"type":"order","id":"3d598f9f-4f7c-42bd-8e69-25302e21f430","version":1},"data":{"order_id":"3d598f9f-4f7c-42bd-8e69-25302e21f430","currency":"USD","items":[{"sku":"SKU-1","quantity":1}]}}`

func TestHandleCommitsOnlyAfterDurableInboxReceipt(t *testing.T) {
	order := []string{}
	err := Handle(context.Background(), "test", Record{Key: []byte("3d598f9f-4f7c-42bd-8e69-25302e21f430"), Value: []byte(sampleRecord)}, receiveFn(func(context.Context, string, []byte) (bool, error) {
		order = append(order, "receive")
		return false, nil
	}), commitFn(func(context.Context, Record) error { order = append(order, "commit"); return nil }))
	if err != nil {
		t.Fatal(err)
	}
	if len(order) != 2 || order[0] != "receive" || order[1] != "commit" {
		t.Fatalf("operation order=%v", order)
	}
}
func TestHandleDoesNotCommitOnInboxFailure(t *testing.T) {
	committed := false
	err := Handle(context.Background(), "test", Record{Key: []byte("3d598f9f-4f7c-42bd-8e69-25302e21f430"), Value: []byte(sampleRecord)}, receiveFn(func(context.Context, string, []byte) (bool, error) { return false, errors.New("db unavailable") }), commitFn(func(context.Context, Record) error { committed = true; return nil }))
	if err == nil || committed {
		t.Fatalf("error=%v committed=%v", err, committed)
	}
}
func TestHandleRejectsWrongKafkaKeyBeforeReceipt(t *testing.T) {
	received := false
	err := Handle(context.Background(), "test", Record{Key: []byte("wrong"), Value: []byte(sampleRecord)}, receiveFn(func(context.Context, string, []byte) (bool, error) { received = true; return false, nil }), commitFn(func(context.Context, Record) error { return nil }))
	if err == nil || received {
		t.Fatalf("error=%v received=%v", err, received)
	}
}

func TestHandleQuarantinesMalformedUnsupportedAndKeyMismatchBeforeCommit(t *testing.T) {
	cases := []struct {
		name   string
		record Record
		reason string
	}{
		{"malformed", Record{Topic: "orders", Partition: 1, Offset: 10, Key: []byte("key"), Value: []byte(`{`)}, "malformed_event"},
		{"unsupported event type", Record{Topic: "orders", Partition: 1, Offset: 11, Key: []byte("3d598f9f-4f7c-42bd-8e69-25302e21f430"), Value: []byte(strings.Replace(sampleRecord, `"order.created"`, `"inventory.reserved"`, 1))}, "unsupported_event_type"},
		{"key mismatch", Record{Topic: "orders", Partition: 1, Offset: 12, Key: []byte("wrong"), Value: []byte(sampleRecord)}, "kafka_key_mismatch"},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			operations := []string{}
			err := Handle(context.Background(), "consumer", test.record,
				receiveFn(func(context.Context, string, []byte) (bool, error) {
					operations = append(operations, "receive")
					return false, nil
				}),
				commitFn(func(context.Context, Record) error { operations = append(operations, "commit"); return nil }),
				quarantineFn(func(_ context.Context, consumer, topic string, partition int32, offset int64, key, payload []byte, reason, _ string) (bool, error) {
					operations = append(operations, "quarantine")
					if consumer != "consumer" || topic != test.record.Topic || partition != test.record.Partition || offset != test.record.Offset || !bytes.Equal(key, test.record.Key) || !bytes.Equal(payload, test.record.Value) || reason != test.reason {
						t.Errorf("quarantine arguments do not preserve source record: consumer=%s topic=%s partition=%d offset=%d reason=%s", consumer, topic, partition, offset, reason)
					}
					return false, nil
				}),
			)
			if err != nil {
				t.Fatal(err)
			}
			if len(operations) != 2 || operations[0] != "quarantine" || operations[1] != "commit" {
				t.Fatalf("operation order=%v", operations)
			}
		})
	}
}

func TestHandleDoesNotCommitWhenQuarantineFails(t *testing.T) {
	committed := false
	quarantineErr := errors.New("database unavailable")
	err := Handle(context.Background(), "consumer", Record{Topic: "orders", Partition: 0, Offset: 2, Value: []byte(`{`)},
		receiveFn(func(context.Context, string, []byte) (bool, error) { return false, nil }),
		commitFn(func(context.Context, Record) error { committed = true; return nil }),
		quarantineFn(func(context.Context, string, string, int32, int64, []byte, []byte, string, string) (bool, error) {
			return false, quarantineErr
		}),
	)
	if err == nil || committed {
		t.Fatalf("error=%v committed=%v", err, committed)
	}
}

func TestHandleOversizedQuarantineCompletesBeforeOffsetCommit(t *testing.T) {
	largeKey := bytes.Repeat([]byte{0x51}, 2<<20+19)
	largePayload := bytes.Repeat([]byte{0x7f}, 2<<20+37)
	operations := []string{}
	err := Handle(context.Background(), "consumer", Record{Topic: "orders", Partition: 3, Offset: 99, Key: largeKey, Value: largePayload},
		receiveFn(func(context.Context, string, []byte) (bool, error) { return false, nil }),
		commitFn(func(context.Context, Record) error { operations = append(operations, "commit"); return nil }),
		quarantineFn(func(_ context.Context, _, topic string, partition int32, offset int64, key, payload []byte, reason, _ string) (bool, error) {
			operations = append(operations, "quarantine committed")
			if topic != "orders" || partition != 3 || offset != 99 || !bytes.Equal(key, largeKey) || !bytes.Equal(payload, largePayload) || reason != "malformed_event" {
				t.Error("oversized Kafka record was not passed intact to durable quarantine")
			}
			return false, nil
		}),
	)
	if err != nil || len(operations) != 2 || operations[0] != "quarantine committed" || operations[1] != "commit" {
		t.Fatalf("error=%v operation order=%v", err, operations)
	}
}

func TestHandleOversizedQuarantineDatabaseFailurePreventsOffsetCommit(t *testing.T) {
	largePayload := bytes.Repeat([]byte{0x7f}, 2<<20+37)
	committed := false
	quarantineErr := errors.New("database unavailable")
	err := Handle(context.Background(), "consumer", Record{Topic: "orders", Partition: 3, Offset: 100, Key: []byte("large-key"), Value: largePayload},
		receiveFn(func(context.Context, string, []byte) (bool, error) { return false, nil }),
		commitFn(func(context.Context, Record) error { committed = true; return nil }),
		quarantineFn(func(_ context.Context, _, _ string, _ int32, _ int64, _ []byte, payload []byte, _ string, _ string) (bool, error) {
			if !bytes.Equal(payload, largePayload) {
				t.Error("oversized payload was not passed intact to quarantine")
			}
			return false, quarantineErr
		}),
	)
	if !errors.Is(err, quarantineErr) || committed {
		t.Fatalf("error=%v committed=%v", err, committed)
	}
}

func TestHandleQuarantinesInboxEventIDConflict(t *testing.T) {
	operations := []string{}
	err := Handle(context.Background(), "consumer", Record{Topic: "orders", Partition: 0, Offset: 3, Key: []byte("3d598f9f-4f7c-42bd-8e69-25302e21f430"), Value: []byte(sampleRecord)},
		receiveFn(func(context.Context, string, []byte) (bool, error) {
			operations = append(operations, "receive")
			return false, conflictingInboxError{}
		}),
		commitFn(func(context.Context, Record) error { operations = append(operations, "commit"); return nil }),
		quarantineFn(func(_ context.Context, _ string, _ string, _ int32, _ int64, _ []byte, _ []byte, reason, _ string) (bool, error) {
			operations = append(operations, reason)
			return false, nil
		}),
	)
	if err != nil || len(operations) != 3 || operations[0] != "receive" || operations[1] != "inbox_event_id_conflict" || operations[2] != "commit" {
		t.Fatalf("error=%v operations=%v", err, operations)
	}
}
