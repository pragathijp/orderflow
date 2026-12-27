package notificationrelay

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/pragathijp/orderflow/internal/domain"
	"github.com/pragathijp/orderflow/internal/notificationcontract"
	"github.com/pragathijp/orderflow/internal/platform/postgres"
	"github.com/pragathijp/orderflow/internal/platform/rabbitmq"
)

type fakeStore struct {
	mu        sync.Mutex
	pending   []postgres.ClaimedNotification
	published []string
	retried   []retryCall
	markErr   error
}

type retryCall struct {
	id    string
	token string
	delay time.Duration
	err   error
}

func (s *fakeStore) ClaimNotificationOutbox(_ context.Context, limit int, _ time.Duration) ([]postgres.ClaimedNotification, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.pending) == 0 {
		return nil, nil
	}
	count := len(s.pending)
	if count > limit {
		count = limit
	}
	claimed := append([]postgres.ClaimedNotification(nil), s.pending[:count]...)
	s.pending = s.pending[count:]
	return claimed, nil
}

func (s *fakeStore) MarkNotificationPublished(_ context.Context, id, _ string, _ time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.markErr != nil {
		return s.markErr
	}
	s.published = append(s.published, id)
	return nil
}

func (s *fakeStore) ScheduleNotificationRetry(_ context.Context, id, token string, delay time.Duration, err error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.retried = append(s.retried, retryCall{id: id, token: token, delay: delay, err: err})
	return nil
}

type fakePublisher struct {
	mu       sync.Mutex
	err      error
	messages []rabbitmq.Message
}

func (p *fakePublisher) Publish(_ context.Context, msg rabbitmq.Message) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.messages = append(p.messages, msg)
	return p.err
}

func (*fakePublisher) Close() error { return nil }

type discardWriter struct{}

func (discardWriter) Write(p []byte) (int, error) { return len(p), nil }

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(discardWriter{}, nil))
}

func makeConfirmedClaim(t *testing.T, orderID, eventID, corrID, token string, attempt int) postgres.ClaimedNotification {
	t.Helper()
	nID, err := domain.DeriveNotificationID(orderID, 5, domain.NotificationTypeOrderConfirmedEmail)
	if err != nil {
		t.Fatal(err)
	}
	data, _ := json.Marshal(domain.OrderConfirmedNotificationData{
		OrderID:              orderID,
		ReservationAttemptID: "d8115f5f-8f46-4f18-bbde-7f476532bc15",
		Currency:             "INR",
		TotalPaise:           12500,
	})
	msg := domain.NotificationMessage{
		NotificationID:   nID,
		OrderID:          orderID,
		EventID:          eventID,
		EventType:        domain.EventInventoryReserved,
		AggregateVersion: 5,
		CorrelationID:    corrID,
		NotificationType: domain.NotificationTypeOrderConfirmedEmail,
		SchemaVersion:    1,
		TemplateKey:      domain.NotificationTemplateOrderConfirmed,
		TemplateVersion:  1,
		Locale:           domain.NotificationDefaultLocale,
		RecipientEmail:   "buyer@example.com",
		CreatedAt:        time.Now().UTC(),
		Data:             data,
	}
	payload, err := notificationcontract.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	return postgres.ClaimedNotification{
		ID:               nID,
		OrderID:          orderID,
		EventID:          eventID,
		EventType:        domain.EventInventoryReserved,
		AggregateVersion: 5,
		CorrelationID:    corrID,
		NotificationType: domain.NotificationTypeOrderConfirmedEmail,
		RecipientEmail:   "buyer@example.com",
		Payload:          payload,
		ClaimToken:       token,
		Attempts:         attempt,
	}
}

func testRelayConfig() Config {
	return Config{
		Exchange:       "orderflow.notifications",
		BatchSize:      10,
		Lease:          time.Minute,
		PublishTimeout: time.Second,
		RetryBaseDelay: time.Second,
		RetryMaxDelay:  30 * time.Second,
	}
}

func TestRelayMarksPublishedOnlyAfterBrokerConfirm(t *testing.T) {
	claim := makeConfirmedClaim(t,
		"3d598f9f-4f7c-42bd-8e69-25302e21f430",
		"163fc09c-a65d-4eeb-a333-6835bc00abcb",
		"4328cd35-caa2-4bc1-8b57-065e4c75c9d8",
		"token-1",
		1,
	)
	store := &fakeStore{pending: []postgres.ClaimedNotification{claim}}
	pub := &fakePublisher{}
	relay, err := New(store, pub, testRelayConfig(), testLogger())
	if err != nil {
		t.Fatal(err)
	}

	published, err := relay.RunOnce(context.Background())
	if err != nil || published != 1 {
		t.Fatalf("RunOnce = (%d, %v), want (1, nil)", published, err)
	}
	if len(pub.messages) != 1 || pub.messages[0].MessageID != claim.ID ||
		pub.messages[0].RoutingKey != domain.NotificationRoutingKeyOrderConfirmedEmail ||
		pub.messages[0].Exchange != "orderflow.notifications" {
		t.Fatalf("unexpected published message: %#v", pub.messages)
	}
	if len(store.published) != 1 || store.published[0] != claim.ID || len(store.retried) != 0 {
		t.Fatalf("unexpected store state: published=%v retried=%v", store.published, store.retried)
	}
}

func TestRelaySchedulesRetryOnConfirmFailureAndUnroutable(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"nack", rabbitmq.ErrPublishNacked},
		{"unroutable", rabbitmq.ErrUnroutable},
		{"broker down", errors.New("connection refused")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			claim := makeConfirmedClaim(t,
				"3d598f9f-4f7c-42bd-8e69-25302e21f430",
				"163fc09c-a65d-4eeb-a333-6835bc00abcb",
				"4328cd35-caa2-4bc1-8b57-065e4c75c9d8",
				"token-1",
				2,
			)
			store := &fakeStore{pending: []postgres.ClaimedNotification{claim}}
			pub := &fakePublisher{err: tc.err}
			relay, err := New(store, pub, testRelayConfig(), testLogger())
			if err != nil {
				t.Fatal(err)
			}
			relay.jitter = func(time.Duration) time.Duration { return 0 }

			published, err := relay.RunOnce(context.Background())
			if err != nil || published != 0 {
				t.Fatalf("RunOnce = (%d, %v), want (0, nil)", published, err)
			}
			if len(store.published) != 0 || len(store.retried) != 1 {
				t.Fatalf("expected retry without publish mark: published=%v retried=%v", store.published, store.retried)
			}
			if store.retried[0].delay != 2*time.Second || !errors.Is(store.retried[0].err, tc.err) {
				t.Fatalf("unexpected retry call: %#v", store.retried[0])
			}
		})
	}
}

func TestRelayDuplicatePublicationPreservesStableNotificationID(t *testing.T) {
	claim := makeConfirmedClaim(t,
		"3d598f9f-4f7c-42bd-8e69-25302e21f430",
		"163fc09c-a65d-4eeb-a333-6835bc00abcb",
		"4328cd35-caa2-4bc1-8b57-065e4c75c9d8",
		"token-1",
		1,
	)
	store := &fakeStore{
		pending: []postgres.ClaimedNotification{claim},
		markErr: errors.New("db commit timeout after confirm"),
	}
	pub := &fakePublisher{}
	relay, err := New(store, pub, testRelayConfig(), testLogger())
	if err != nil {
		t.Fatal(err)
	}

	// First run publishes to broker, but DB mark fails -> stays unpublished.
	if published, err := relay.RunOnce(context.Background()); err != nil || published != 0 {
		t.Fatalf("first RunOnce = (%d, %v), want (0, nil)", published, err)
	}
	if len(store.published) != 0 {
		t.Fatal("failed DB mark must not record published")
	}

	// Reclaimed attempt republishes the exact same stable notification ID.
	reclaimed := claim
	reclaimed.ClaimToken = "token-2"
	reclaimed.Attempts = 2
	store.mu.Lock()
	store.pending = []postgres.ClaimedNotification{reclaimed}
	store.markErr = nil
	store.mu.Unlock()

	if published, err := relay.RunOnce(context.Background()); err != nil || published != 1 {
		t.Fatalf("second RunOnce = (%d, %v), want (1, nil)", published, err)
	}
	if len(pub.messages) != 2 || pub.messages[0].MessageID != pub.messages[1].MessageID {
		t.Fatalf("republished message ID changed: %#v", pub.messages)
	}
	if len(store.published) != 1 || store.published[0] != claim.ID {
		t.Fatalf("unexpected published list: %v", store.published)
	}
}

func TestRelayRejectsMismatchedRowMetadata(t *testing.T) {
	claim := makeConfirmedClaim(t,
		"3d598f9f-4f7c-42bd-8e69-25302e21f430",
		"163fc09c-a65d-4eeb-a333-6835bc00abcb",
		"4328cd35-caa2-4bc1-8b57-065e4c75c9d8",
		"token-1",
		1,
	)
	claim.RecipientEmail = "other@example.com"
	store := &fakeStore{pending: []postgres.ClaimedNotification{claim}}
	pub := &fakePublisher{}
	relay, err := New(store, pub, testRelayConfig(), testLogger())
	if err != nil {
		t.Fatal(err)
	}

	published, err := relay.RunOnce(context.Background())
	if err != nil || published != 0 {
		t.Fatalf("RunOnce = (%d, %v), want (0, nil)", published, err)
	}
	if len(pub.messages) != 0 || len(store.retried) != 1 {
		t.Fatalf("expected invalid row to be skipped from publish and scheduled for retry: msgs=%d retried=%d", len(pub.messages), len(store.retried))
	}
}

func TestConcurrentRelaysClaimDisjointNotifications(t *testing.T) {
	first := makeConfirmedClaim(t,
		"3d598f9f-4f7c-42bd-8e69-25302e21f430",
		"163fc09c-a65d-4eeb-a333-6835bc00abcb",
		"4328cd35-caa2-4bc1-8b57-065e4c75c9d8",
		"token-a",
		1,
	)
	second := makeConfirmedClaim(t,
		"c9554e2a-e25c-4ba4-a797-ef12032e201d",
		"263fc09c-a65d-4eeb-a333-6835bc00abcb",
		"5328cd35-caa2-4bc1-8b57-065e4c75c9d8",
		"token-b",
		1,
	)
	store := &fakeStore{pending: []postgres.ClaimedNotification{first, second}}
	cfg := testRelayConfig()
	cfg.BatchSize = 1

	var pubs [2]*fakePublisher
	var wg sync.WaitGroup
	for i := range pubs {
		pubs[i] = &fakePublisher{}
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			relay, err := New(store, pubs[i], cfg, testLogger())
			if err != nil {
				t.Errorf("New: %v", err)
				return
			}
			if _, err := relay.RunOnce(context.Background()); err != nil {
				t.Errorf("RunOnce: %v", err)
			}
		}(i)
	}
	wg.Wait()

	if len(store.published) != 2 {
		t.Fatalf("published=%v, want 2", store.published)
	}
	for i, pub := range pubs {
		if len(pub.messages) != 1 {
			t.Errorf("publisher %d sent %d messages, want 1", i, len(pub.messages))
		}
	}
}
