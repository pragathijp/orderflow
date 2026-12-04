package kafka

import (
	"context"
	"errors"
	"testing"
)

type receiveFn func(context.Context, string, []byte) (bool, error)

func (f receiveFn) Receive(ctx context.Context, name string, raw []byte) (bool, error) {
	return f(ctx, name, raw)
}

type commitFn func(context.Context, Record) error

func (f commitFn) Commit(ctx context.Context, r Record) error { return f(ctx, r) }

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
