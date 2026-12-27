package rabbitmq

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type fakeConfirm struct {
	done  chan struct{}
	acked bool
}

func newFakeConfirm(acked bool, closed bool) *fakeConfirm {
	fc := &fakeConfirm{done: make(chan struct{}), acked: acked}
	if closed {
		close(fc.done)
	}
	return fc
}

func (c *fakeConfirm) Done() <-chan struct{} { return c.done }
func (c *fakeConfirm) Acked() bool           { return c.acked }

type fakeSession struct {
	mu           sync.Mutex
	topology     []Topology
	published    []Message
	returns      chan amqp.Return
	chClosed     chan *amqp.Error
	connClosed   chan *amqp.Error
	declareErr   error
	publishFn    func(ctx context.Context, msg Message) (ConfirmHandle, error)
	closed       bool
	closeCounter int
}

func newFakeSession() *fakeSession {
	return &fakeSession{
		returns:    make(chan amqp.Return, 16),
		chClosed:   make(chan *amqp.Error, 1),
		connClosed: make(chan *amqp.Error, 1),
	}
}

func (s *fakeSession) DeclareTopology(topo Topology) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.declareErr != nil {
		return s.declareErr
	}
	s.topology = append(s.topology, topo)
	return nil
}

func (s *fakeSession) PublishConfirm(ctx context.Context, msg Message) (ConfirmHandle, error) {
	s.mu.Lock()
	s.published = append(s.published, msg)
	fn := s.publishFn
	s.mu.Unlock()
	if fn != nil {
		return fn(ctx, msg)
	}
	return newFakeConfirm(true, true), nil
}

func (s *fakeSession) Returns() <-chan amqp.Return          { return s.returns }
func (s *fakeSession) ChannelClosed() <-chan *amqp.Error    { return s.chClosed }
func (s *fakeSession) ConnectionClosed() <-chan *amqp.Error { return s.connClosed }
func (s *fakeSession) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	s.closeCounter++
	return nil
}

func defaultTestTopology() Topology {
	return Topology{
		Exchange:      "orderflow.notifications",
		Queue:         "notification.email.v1",
		BindingKey:    "notification.email.#",
		DLX:           "orderflow.notifications.dlx",
		DLQ:           "notification.email.dlq",
		DLQRoutingKey: "notification.email.dlq",
	}
}

func defaultTestMessage(id string) Message {
	return Message{
		Exchange:      "orderflow.notifications",
		RoutingKey:    "notification.email.order.confirmed.v1",
		MessageID:     id,
		CorrelationID: "4328cd35-caa2-4bc1-8b57-065e4c75c9d8",
		Type:          "order.confirmed.email.v1",
		Body:          []byte(`{"ok":true}`),
	}
}

func silentLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(discardWriter{}, nil))
}

type discardWriter struct{}

func (discardWriter) Write(p []byte) (int, error) { return len(p), nil }

func TestConfirmPublisherAckSuccessAndTopology(t *testing.T) {
	sess := newFakeSession()
	pub, err := NewConfirmPublisher(Options{
		Topology:       defaultTestTopology(),
		DialTimeout:    time.Second,
		PublishTimeout: time.Second,
		Logger:         silentLogger(),
		Dial: func(context.Context, time.Duration) (Session, error) {
			return sess, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = pub.Close() }()

	if err := pub.Publish(context.Background(), defaultTestMessage("notif-1")); err != nil {
		t.Fatalf("Publish failed: %v", err)
	}
	if len(sess.topology) != 1 || len(sess.published) != 1 {
		t.Fatalf("topology=%d published=%d, want 1 and 1", len(sess.topology), len(sess.published))
	}
	if sess.published[0].ContentType != "application/json" || sess.published[0].Timestamp.IsZero() {
		t.Fatalf("publisher did not fill defaults: %#v", sess.published[0])
	}
}

func TestConfirmPublisherNackReturnsError(t *testing.T) {
	sess := newFakeSession()
	sess.publishFn = func(context.Context, Message) (ConfirmHandle, error) {
		return newFakeConfirm(false, true), nil
	}
	pub, err := NewConfirmPublisher(Options{
		Topology:       defaultTestTopology(),
		DialTimeout:    time.Second,
		PublishTimeout: time.Second,
		Logger:         silentLogger(),
		Dial:           func(context.Context, time.Duration) (Session, error) { return sess, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = pub.Close() }()

	err = pub.Publish(context.Background(), defaultTestMessage("notif-nack"))
	if !errors.Is(err, ErrPublishNacked) {
		t.Fatalf("Publish error = %v, want ErrPublishNacked", err)
	}
}

func TestConfirmPublisherDetectsUnroutableReturnEvenWithAck(t *testing.T) {
	sess := newFakeSession()
	sess.publishFn = func(_ context.Context, msg Message) (ConfirmHandle, error) {
		// Simulate AMQP 0-9-1 ordering: basic.return queued right before basic.ack.
		sess.returns <- amqp.Return{
			ReplyCode:  312,
			ReplyText:  "NO_ROUTE",
			Exchange:   msg.Exchange,
			RoutingKey: msg.RoutingKey,
			MessageId:  msg.MessageID,
		}
		return newFakeConfirm(true, true), nil
	}
	pub, err := NewConfirmPublisher(Options{
		Topology:       defaultTestTopology(),
		DialTimeout:    time.Second,
		PublishTimeout: time.Second,
		Logger:         silentLogger(),
		Dial:           func(context.Context, time.Duration) (Session, error) { return sess, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = pub.Close() }()

	err = pub.Publish(context.Background(), defaultTestMessage("notif-unroutable"))
	if !errors.Is(err, ErrUnroutable) {
		t.Fatalf("Publish error = %v, want ErrUnroutable", err)
	}
	if sess.closed {
		t.Fatal("healthy session should not be torn down on unroutable return")
	}

	// Next routable publish on the same healthy session succeeds.
	sess.mu.Lock()
	sess.publishFn = func(context.Context, Message) (ConfirmHandle, error) {
		return newFakeConfirm(true, true), nil
	}
	sess.mu.Unlock()
	if err := pub.Publish(context.Background(), defaultTestMessage("notif-ok")); err != nil {
		t.Fatalf("subsequent routable Publish failed: %v", err)
	}
}

func TestConfirmPublisherTimeoutResetsSessionAndRecovers(t *testing.T) {
	first := newFakeSession()
	first.publishFn = func(context.Context, Message) (ConfirmHandle, error) {
		return newFakeConfirm(false, false), nil // never confirms
	}
	second := newFakeSession()
	dials := 0
	pub, err := NewConfirmPublisher(Options{
		Topology:       defaultTestTopology(),
		DialTimeout:    time.Second,
		PublishTimeout: 50 * time.Millisecond,
		Logger:         silentLogger(),
		Dial: func(context.Context, time.Duration) (Session, error) {
			dials++
			if dials == 1 {
				return first, nil
			}
			return second, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = pub.Close() }()

	err = pub.Publish(context.Background(), defaultTestMessage("notif-timeout"))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("timeout Publish error = %v, want DeadlineExceeded", err)
	}
	if !first.closed {
		t.Fatal("timed-out session must be closed and reset")
	}
	if err := pub.Publish(context.Background(), defaultTestMessage("notif-timeout")); err != nil {
		t.Fatalf("recovery Publish failed: %v", err)
	}
	if dials != 2 {
		t.Fatalf("dials = %d, want 2", dials)
	}
}

func TestConfirmPublisherRecoversFromBrokerUnavailableAndChannelClose(t *testing.T) {
	dialErr := errors.New("broker down")
	var failDial bool
	var current *fakeSession
	dials := 0
	pub, err := NewConfirmPublisher(Options{
		Topology:       defaultTestTopology(),
		DialTimeout:    time.Second,
		PublishTimeout: time.Second,
		Logger:         silentLogger(),
		Dial: func(context.Context, time.Duration) (Session, error) {
			dials++
			if failDial {
				return nil, dialErr
			}
			current = newFakeSession()
			return current, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = pub.Close() }()

	failDial = true
	if err := pub.Publish(context.Background(), defaultTestMessage("notif-1")); !errors.Is(err, dialErr) {
		t.Fatalf("Publish while down = %v, want %v", err, dialErr)
	}

	failDial = false
	if err := pub.Publish(context.Background(), defaultTestMessage("notif-1")); err != nil {
		t.Fatalf("Publish after broker recovery failed: %v", err)
	}

	// Simulate broker closing the channel mid-flight.
	current.chClosed <- &amqp.Error{Code: 320, Reason: "CONNECTION_FORCED"}
	if err := pub.Publish(context.Background(), defaultTestMessage("notif-2")); err != nil {
		t.Fatalf("Publish after channel close reconnect failed: %v", err)
	}
	if dials != 3 {
		t.Fatalf("dials = %d, want 3", dials)
	}
}

func TestConfirmPublisherRejectsInvalidMessages(t *testing.T) {
	pub, err := NewConfirmPublisher(Options{
		Topology:       defaultTestTopology(),
		DialTimeout:    time.Second,
		PublishTimeout: time.Second,
		Logger:         silentLogger(),
		Dial: func(context.Context, time.Duration) (Session, error) {
			t.Fatal("dial should not be called for invalid message")
			return nil, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, msg := range []Message{
		{RoutingKey: "k", MessageID: "id", Body: []byte("x")},
		{Exchange: "e", MessageID: "id", Body: []byte("x")},
		{Exchange: "e", RoutingKey: "k", Body: []byte("x")},
		{Exchange: "e", RoutingKey: "k", MessageID: "id"},
	} {
		if err := pub.Publish(context.Background(), msg); err == nil {
			t.Fatalf("expected invalid message %#v to fail", msg)
		}
	}
}
