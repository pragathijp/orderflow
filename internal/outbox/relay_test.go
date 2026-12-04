package outbox

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/pragathijp/orderflow/internal/platform/postgres"
)

const relayEventID = "163fc09c-a65d-4eeb-a333-6835bc00abcb"
const relayEventID2 = "d8115f5f-8f46-4f18-bbde-7f476532bc15"

type fakeStore struct {
	mu        sync.Mutex
	pending   []postgres.ClaimedOutboxEvent
	published []string
	released  []string
	markErr   error
}

func (s *fakeStore) ClaimOutbox(_ context.Context, limit int, _ time.Duration) ([]postgres.ClaimedOutboxEvent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.pending) == 0 {
		return nil, nil
	}
	count := len(s.pending)
	if count > limit {
		count = limit
	}
	claimed := append([]postgres.ClaimedOutboxEvent(nil), s.pending[:count]...)
	s.pending = s.pending[count:]
	return claimed, nil
}
func (s *fakeStore) MarkOutboxPublished(_ context.Context, id, token string, _ time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.markErr != nil {
		return s.markErr
	}
	s.published = append(s.published, id)
	return nil
}
func (s *fakeStore) ReleaseOutboxClaim(_ context.Context, id, token string, _ error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.released = append(s.released, id)
	return nil
}

type fakePublisher struct {
	mu    sync.Mutex
	err   error
	calls int
	order *[]string
}

func (p *fakePublisher) Publish(_ context.Context, _, _ string, _ []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls++
	if p.order != nil {
		*p.order = append(*p.order, "publish")
	}
	return p.err
}
func (*fakePublisher) Close() {}
func TestRelayMarksOnlyAfterBrokerAcknowledgement(t *testing.T) {
	payload := []byte(`{"id":"163fc09c-a65d-4eeb-a333-6835bc00abcb","type":"order.created","schema_version":1,"occurred_at":"2026-01-02T03:04:05Z","correlation_id":"4328cd35-caa2-4bc1-8b57-065e4c75c9d8","causation_id":null,"aggregate":{"type":"order","id":"3d598f9f-4f7c-42bd-8e69-25302e21f430","version":1},"data":{"order_id":"3d598f9f-4f7c-42bd-8e69-25302e21f430","currency":"USD","items":[{"sku":"SKU-1","quantity":1}]}}`)
	store := &fakeStore{pending: []postgres.ClaimedOutboxEvent{{ID: relayEventID, ClaimToken: "claim", AggregateID: "3d598f9f-4f7c-42bd-8e69-25302e21f430", Payload: payload}}}
	order := []string{}
	pub := &fakePublisher{order: &order}
	r := New(store, pub, "orders", 10, time.Minute, time.Second, slog.New(slog.NewTextHandler(discardWriter{}, nil)))
	count, err := r.RunOnce(context.Background())
	if err != nil || count != 1 {
		t.Fatalf("RunOnce=(%d,%v)", count, err)
	}
	if len(order) != 1 || order[0] != "publish" || len(store.published) != 1 || len(store.released) != 0 {
		t.Fatalf("unexpected state order=%v published=%v released=%v", order, store.published, store.released)
	}
}
func TestRelayReleasesAfterPublishFailure(t *testing.T) {
	store := &fakeStore{pending: []postgres.ClaimedOutboxEvent{{ID: "evt", ClaimToken: "claim", AggregateID: "3d598f9f-4f7c-42bd-8e69-25302e21f430", Payload: []byte(`bad`)}}}
	r := New(store, &fakePublisher{}, "orders", 1, time.Minute, time.Second, slog.New(slog.NewTextHandler(discardWriter{}, nil)))
	count, err := r.RunOnce(context.Background())
	if err != nil || count != 0 {
		t.Fatalf("RunOnce=(%d,%v)", count, err)
	}
	if len(store.published) != 0 || len(store.released) != 1 {
		t.Fatalf("failed event state published=%v released=%v", store.published, store.released)
	}
}
func TestRelayLeavesAmbiguousPublicationRecoverable(t *testing.T) {
	store := &fakeStore{pending: []postgres.ClaimedOutboxEvent{{ID: relayEventID, ClaimToken: "claim", AggregateID: "3d598f9f-4f7c-42bd-8e69-25302e21f430", Payload: []byte(`{"id":"163fc09c-a65d-4eeb-a333-6835bc00abcb","type":"order.created","schema_version":1,"occurred_at":"2026-01-02T03:04:05Z","correlation_id":"4328cd35-caa2-4bc1-8b57-065e4c75c9d8","causation_id":null,"aggregate":{"type":"order","id":"3d598f9f-4f7c-42bd-8e69-25302e21f430","version":1},"data":{"order_id":"3d598f9f-4f7c-42bd-8e69-25302e21f430","currency":"USD","items":[{"sku":"SKU-1","quantity":1}]}}`)}}}
	store.markErr = errors.New("database commit response lost")
	r := New(store, &fakePublisher{}, "orders", 1, time.Minute, time.Second, slog.New(slog.NewTextHandler(discardWriter{}, nil)))
	if _, err := r.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.published) != 0 {
		t.Fatal("ambiguous mark must remain recoverable by lease expiry")
	}
}

func TestConcurrentRelaysClaimDisjointEvents(t *testing.T) {
	firstID, secondID := "3d598f9f-4f7c-42bd-8e69-25302e21f430", "c9554e2a-e25c-4ba4-a797-ef12032e201d"
	store := &fakeStore{pending: []postgres.ClaimedOutboxEvent{{ID: relayEventID, ClaimToken: "a", AggregateID: firstID, Payload: eventPayload(relayEventID, firstID)}, {ID: relayEventID2, ClaimToken: "b", AggregateID: secondID, Payload: eventPayload(relayEventID2, secondID)}}}
	var publishers [2]*fakePublisher
	for i := range publishers {
		publishers[i] = &fakePublisher{}
	}
	var wg sync.WaitGroup
	for i := range publishers {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			relay := New(store, publishers[i], "orders", 1, time.Minute, time.Second, slog.New(slog.NewTextHandler(discardWriter{}, nil)))
			if _, err := relay.RunOnce(context.Background()); err != nil {
				t.Errorf("RunOnce: %v", err)
			}
		}(i)
	}
	wg.Wait()
	store.mu.Lock()
	defer store.mu.Unlock()
	if len(store.published) != 2 {
		t.Fatalf("published %v", store.published)
	}
	for _, publisher := range publishers {
		if publisher.calls != 1 {
			t.Errorf("publisher calls=%d, want 1", publisher.calls)
		}
	}
}

func eventPayload(eventID, aggregateID string) []byte {
	return []byte(`{"id":"` + eventID + `","type":"order.created","schema_version":1,"occurred_at":"2026-01-02T03:04:05Z","correlation_id":"4328cd35-caa2-4bc1-8b57-065e4c75c9d8","causation_id":null,"aggregate":{"type":"order","id":"` + aggregateID + `","version":1},"data":{"order_id":"` + aggregateID + `","currency":"USD","items":[{"sku":"SKU-1","quantity":1}]}}`)
}

type discardWriter struct{}

func (discardWriter) Write(p []byte) (int, error) { return len(p), nil }
