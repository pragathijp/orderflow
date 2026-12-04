package kafka

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/pragathijp/orderflow/internal/domain"
	"github.com/pragathijp/orderflow/internal/eventcontract"
)

func TestLocalKafkaProducer(t *testing.T) {
	brokersValue := os.Getenv("ORDERFLOW_KAFKA_TEST_BROKERS")
	topic := os.Getenv("ORDERFLOW_KAFKA_TEST_TOPIC")
	if brokersValue == "" || topic == "" {
		t.Skip("set ORDERFLOW_KAFKA_TEST_BROKERS and ORDERFLOW_KAFKA_TEST_TOPIC for a pre-created local Kafka topic")
	}
	brokers := strings.Split(brokersValue, ",")
	for _, broker := range brokers {
		host, _, err := net.SplitHostPort(strings.TrimSpace(broker))
		if err != nil {
			t.Fatalf("invalid local Kafka broker %q: %v", broker, err)
		}
		if ip := net.ParseIP(host); ip != nil && !ip.IsLoopback() || ip == nil && !strings.EqualFold(host, "localhost") {
			t.Fatalf("Kafka integration tests are restricted to loopback brokers, got %q", host)
		}
	}
	orderID, err := domain.NewID()
	if err != nil {
		t.Fatal(err)
	}
	eventID, err := domain.NewID()
	if err != nil {
		t.Fatal(err)
	}
	correlationID, err := domain.NewID()
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(domain.OrderCreatedData{OrderID: orderID, Currency: "USD", Items: []domain.CreateOrderItem{{SKU: "KAFKA-TEST", Quantity: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	payload, err := eventcontract.Marshal(domain.EventEnvelope{ID: eventID, Type: "order.created", SchemaVersion: 1, OccurredAt: time.Now().UTC(), CorrelationID: correlationID, Aggregate: domain.EventAggregate{Type: "order", ID: orderID, Version: 1}, Data: data})
	if err != nil {
		t.Fatal(err)
	}
	producer, err := NewProducer(brokers, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := producer.Publish(ctx, topic, orderID, payload); err != nil {
		t.Fatal(err)
	}
	groupID, err := domain.NewID()
	if err != nil {
		t.Fatal(err)
	}
	consumer, err := NewConsumer(brokers, topic, "orderflow-kafka-smoke-"+groupID, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	received := make(chan []byte, 1)
	receiver := receiveFn(func(_ context.Context, _ string, value []byte) (bool, error) {
		received <- append([]byte(nil), value...)
		return false, nil
	})
	if ok, err := consumer.RunOnce(ctx, receiver); err != nil || !ok {
		t.Fatalf("consumer RunOnce=(%v,%v)", ok, err)
	}
	select {
	case value := <-received:
		event, err := eventcontract.Unmarshal(value)
		if err != nil {
			t.Fatal(err)
		}
		if event.ID != eventID {
			t.Fatalf("consumed event id=%s, want %s", event.ID, eventID)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for locally produced Kafka event")
	}
}
