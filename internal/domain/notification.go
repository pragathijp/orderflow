package domain

import (
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
)

const (
	NotificationTypeOrderConfirmedEmail       = "order.confirmed.email.v1"
	NotificationTypeOrderInventoryFailedEmail = "order.failed.inventory.email.v1"

	NotificationTemplateOrderConfirmed       = "order.confirmed"
	NotificationTemplateOrderInventoryFailed = "order.failed.inventory"

	NotificationRoutingKeyOrderConfirmedEmail       = "notification.email.order.confirmed.v1"
	NotificationRoutingKeyOrderInventoryFailedEmail = "notification.email.order.failed.inventory.v1"

	NotificationStatusPending    = "PENDING"
	NotificationStatusPublishing = "PUBLISHING"
	NotificationStatusPublished  = "PUBLISHED"

	NotificationDefaultLocale = "en"
)

// notificationIDNamespace is a fixed RFC 4122 UUID namespace reserved for
// deterministic OrderFlow notification IDs derived via UUID v5.
var notificationIDNamespace = [16]byte{
	0xa8, 0xf1, 0xe6, 0xc2,
	0x5b, 0x3d,
	0x4f, 0x8a,
	0x9c, 0x7e,
	0x2d, 0x1b, 0x4e, 0x6f, 0x8a, 0x01,
}

// NotificationMessage is the durable notification intent envelope stored in
// notification_outbox and published as a persistent RabbitMQ message.
type NotificationMessage struct {
	NotificationID   string          `json:"notification_id"`
	OrderID          string          `json:"order_id"`
	EventID          string          `json:"event_id"`
	EventType        string          `json:"event_type"`
	AggregateVersion int64           `json:"aggregate_version"`
	CorrelationID    string          `json:"correlation_id"`
	NotificationType string          `json:"notification_type"`
	SchemaVersion    int             `json:"schema_version"`
	TemplateKey      string          `json:"template_key"`
	TemplateVersion  int             `json:"template_version"`
	Locale           string          `json:"locale"`
	RecipientEmail   string          `json:"recipient_email"`
	CreatedAt        time.Time       `json:"created_at"`
	Data             json.RawMessage `json:"data"`
}

// OrderConfirmedNotificationData carries the minimal rendering fields for an
// order confirmation email triggered by inventory.reserved.
type OrderConfirmedNotificationData struct {
	OrderID              string `json:"order_id"`
	ReservationAttemptID string `json:"reservation_attempt_id"`
	Currency             string `json:"currency"`
	TotalPaise           int64  `json:"total_paise"`
}

// OrderInventoryFailedNotificationData carries the minimal rendering fields for
// an order failure email triggered by inventory.failed.
type OrderInventoryFailedNotificationData struct {
	OrderID              string `json:"order_id"`
	ReservationAttemptID string `json:"reservation_attempt_id"`
	FailureCode          string `json:"failure_code"`
}

// DeriveNotificationID computes a deterministic UUID v5 from the order ID,
// aggregate version, and notification type so retries and replays preserve the
// same stable notification identity.
func DeriveNotificationID(orderID string, aggregateVersion int64, notificationType string) (string, error) {
	normalizedOrderID := strings.ToLower(strings.TrimSpace(orderID))
	normalizedType := strings.TrimSpace(notificationType)
	if normalizedOrderID == "" || aggregateVersion < 1 || normalizedType == "" {
		return "", fmt.Errorf("order ID, positive aggregate version, and notification type are required")
	}
	name := normalizedOrderID + ":" + strconv.FormatInt(aggregateVersion, 10) + ":" + normalizedType
	sum := sha1.New()
	sum.Write(notificationIDNamespace[:])
	sum.Write([]byte(name))
	digest := sum.Sum(nil)

	var id [16]byte
	copy(id[:], digest[:16])
	id[6] = (id[6] & 0x0f) | 0x50 // version 5
	id[8] = (id[8] & 0x3f) | 0x80 // RFC 4122 variant

	encoded := make([]byte, 36)
	hex.Encode(encoded[0:8], id[0:4])
	encoded[8] = '-'
	hex.Encode(encoded[9:13], id[4:6])
	encoded[13] = '-'
	hex.Encode(encoded[14:18], id[6:8])
	encoded[18] = '-'
	hex.Encode(encoded[19:23], id[8:10])
	encoded[23] = '-'
	hex.Encode(encoded[24:36], id[10:16])
	return string(encoded), nil
}
