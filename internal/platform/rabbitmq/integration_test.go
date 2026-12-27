package rabbitmq_test

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/pragathijp/orderflow/internal/domain"
	"github.com/pragathijp/orderflow/internal/platform/rabbitmq"
	amqp "github.com/rabbitmq/amqp091-go"
)

func TestLocalRabbitMQPublisherConfirmAndUnroutable(t *testing.T) {
	brokerURL := os.Getenv("ORDERFLOW_RABBITMQ_TEST_URL")
	if brokerURL == "" {
		t.Skip("set ORDERFLOW_RABBITMQ_TEST_URL to a loopback RabbitMQ URL (e.g. amqp://guest:guest@127.0.0.1:5672/) to run RabbitMQ integration tests")
	}
	parsed, err := url.Parse(brokerURL)
	if err != nil || (parsed.Scheme != "amqp" && parsed.Scheme != "amqps") {
		t.Fatal("ORDERFLOW_RABBITMQ_TEST_URL must be a valid amqp:// or amqps:// URL")
	}
	host := strings.ToLower(parsed.Hostname())
	if host != "127.0.0.1" && host != "localhost" {
		t.Fatalf("ORDERFLOW_RABBITMQ_TEST_URL must target loopback only, got %q", host)
	}

	suffix, err := domain.NewID()
	if err != nil {
		t.Fatal(err)
	}
	suffix = strings.ReplaceAll(suffix, "-", "")[:12]
	topo := rabbitmq.Topology{
		Exchange:      fmt.Sprintf("orderflow.notifications.test.%s", suffix),
		Queue:         fmt.Sprintf("notification.email.test.%s", suffix),
		BindingKey:    "notification.email.#",
		DLX:           fmt.Sprintf("orderflow.notifications.dlx.test.%s", suffix),
		DLQ:           fmt.Sprintf("notification.email.dlq.test.%s", suffix),
		DLQRoutingKey: "notification.email.dlq",
	}

	t.Cleanup(func() {
		conn, err := amqp.Dial(brokerURL)
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		ch, err := conn.Channel()
		if err != nil {
			return
		}
		defer func() { _ = ch.Close() }()
		_, _ = ch.QueueDelete(topo.Queue, false, false, false)
		_, _ = ch.QueueDelete(topo.DLQ, false, false, false)
		_ = ch.ExchangeDelete(topo.Exchange, false, false)
		_ = ch.ExchangeDelete(topo.DLX, false, false)
	})

	pub, err := rabbitmq.NewConfirmPublisher(rabbitmq.Options{
		URL:            brokerURL,
		Topology:       topo,
		DialTimeout:    5 * time.Second,
		PublishTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = pub.Close() }()

	ctx := context.Background()
	if err := pub.EnsureTopology(ctx); err != nil {
		t.Fatalf("EnsureTopology failed: %v", err)
	}

	msgID, err := domain.NewID()
	if err != nil {
		t.Fatal(err)
	}
	corrID, err := domain.NewID()
	if err != nil {
		t.Fatal(err)
	}
	msg := rabbitmq.Message{
		Exchange:      topo.Exchange,
		RoutingKey:    domain.NotificationRoutingKeyOrderConfirmedEmail,
		MessageID:     msgID,
		CorrelationID: corrID,
		Type:          domain.NotificationTypeOrderConfirmedEmail,
		ContentType:   "application/json",
		Body:          []byte(`{"notification_id":"` + msgID + `"}`),
		Headers:       map[string]any{"schema_version": 1},
	}

	// Routable publish succeeds and is confirmed persistent.
	if err := pub.Publish(ctx, msg); err != nil {
		t.Fatalf("routable Publish failed: %v", err)
	}
	// Duplicate publish preserves the same stable message ID.
	if err := pub.Publish(ctx, msg); err != nil {
		t.Fatalf("duplicate Publish failed: %v", err)
	}

	// Unroutable routing key must be rejected as ErrUnroutable.
	unroutable := msg
	unroutable.MessageID, _ = domain.NewID()
	unroutable.RoutingKey = "unroutable.channel.v1"
	if err := pub.Publish(ctx, unroutable); !errors.Is(err, rabbitmq.ErrUnroutable) {
		t.Fatalf("unroutable Publish error = %v, want ErrUnroutable", err)
	}

	// Verify both confirmed persistent deliveries arrived in the durable queue.
	conn, err := amqp.Dial(brokerURL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ch.Close() }()

	for i := 0; i < 2; i++ {
		d, ok, err := ch.Get(topo.Queue, true)
		if err != nil || !ok {
			t.Fatalf("delivery %d missing: ok=%v err=%v", i, ok, err)
		}
		if d.MessageId != msgID || d.CorrelationId != corrID || d.DeliveryMode != amqp.Persistent || d.Type != domain.NotificationTypeOrderConfirmedEmail {
			t.Fatalf("delivery %d metadata mismatch: id=%s corr=%s mode=%d type=%s", i, d.MessageId, d.CorrelationId, d.DeliveryMode, d.Type)
		}
	}
	if _, ok, err := ch.Get(topo.Queue, true); err != nil || ok {
		t.Fatalf("unexpected extra message in queue: ok=%v err=%v", ok, err)
	}
}
