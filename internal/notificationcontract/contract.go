// Package notificationcontract validates and serializes durable notification messages
// and recipient email addresses.
package notificationcontract

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/mail"
	"regexp"
	"strings"
	"unicode"

	"github.com/pragathijp/orderflow/internal/domain"
)

const (
	MaxNotificationBytes = 64 << 10 // 64 KiB
	MaxEmailBytes        = 254
	MaxLocalPartBytes    = 64
	MaxDomainLabelBytes  = 63
	CurrentSchemaVersion = 1
)

var uuidPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[1-8][0-9a-fA-F]{3}-[89aAbB][0-9a-fA-F]{3}-[0-9a-fA-F]{12}$`)

// NormalizeAndValidateEmail trims surrounding whitespace, lowercases the domain
// portion, and validates that value is a single plain email address without
// display names, comments, whitespace, or control characters.
func NormalizeAndValidateEmail(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", nil
	}
	if len(trimmed) > MaxEmailBytes {
		return "", fmt.Errorf("notification_email must be at most %d characters", MaxEmailBytes)
	}
	for _, r := range trimmed {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return "", errors.New("notification_email must not contain whitespace or control characters")
		}
	}
	parsed, err := mail.ParseAddress(trimmed)
	if err != nil || parsed.Address != trimmed {
		return "", errors.New("notification_email must be a valid email address")
	}
	at := strings.LastIndex(trimmed, "@")
	if at <= 0 || at != strings.Index(trimmed, "@") {
		return "", errors.New("notification_email must contain a single '@' separator")
	}
	local := trimmed[:at]
	dom := strings.ToLower(trimmed[at+1:])
	if len(local) == 0 || len(local) > MaxLocalPartBytes {
		return "", fmt.Errorf("notification_email local part must be 1 to %d characters", MaxLocalPartBytes)
	}
	if len(dom) == 0 || !strings.Contains(dom, ".") || strings.HasPrefix(dom, ".") || strings.HasSuffix(dom, ".") {
		return "", errors.New("notification_email domain must be a valid dotted host name")
	}
	for _, label := range strings.Split(dom, ".") {
		if len(label) == 0 || len(label) > MaxDomainLabelBytes || strings.HasPrefix(label, "-") || strings.HasSuffix(label, "-") {
			return "", errors.New("notification_email domain contains an invalid label")
		}
		for _, r := range label {
			if !((r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-') {
				return "", errors.New("notification_email domain contains an unsupported character")
			}
		}
	}
	return local + "@" + dom, nil
}

// RoutingKeyForType returns the RabbitMQ topic routing key for a supported
// notification type.
func RoutingKeyForType(notificationType string) (string, error) {
	switch notificationType {
	case domain.NotificationTypeOrderConfirmedEmail:
		return domain.NotificationRoutingKeyOrderConfirmedEmail, nil
	case domain.NotificationTypeOrderInventoryFailedEmail:
		return domain.NotificationRoutingKeyOrderInventoryFailedEmail, nil
	default:
		return "", fmt.Errorf("unsupported notification type %q", notificationType)
	}
}

func Marshal(msg domain.NotificationMessage) ([]byte, error) {
	if err := Validate(msg); err != nil {
		return nil, err
	}
	msg.CreatedAt = msg.CreatedAt.UTC()
	encoded, err := json.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("encode notification message: %w", err)
	}
	if len(encoded) > MaxNotificationBytes {
		return nil, fmt.Errorf("notification message exceeds %d bytes", MaxNotificationBytes)
	}
	return encoded, nil
}

func Unmarshal(encoded []byte) (domain.NotificationMessage, error) {
	var msg domain.NotificationMessage
	if len(encoded) > MaxNotificationBytes {
		return msg, fmt.Errorf("notification message exceeds %d bytes", MaxNotificationBytes)
	}
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	if err := decoder.Decode(&msg); err != nil {
		return msg, fmt.Errorf("decode notification message: %w", err)
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return msg, errors.New("decode notification message: trailing JSON value")
	}
	if err := Validate(msg); err != nil {
		return msg, err
	}
	return msg, nil
}

func Validate(msg domain.NotificationMessage) error {
	if !validUUID(msg.NotificationID) || !validUUID(msg.OrderID) || !validUUID(msg.EventID) || !validUUID(msg.CorrelationID) {
		return errors.New("notification_id, order_id, event_id, and correlation_id must be UUIDs")
	}
	if msg.SchemaVersion != CurrentSchemaVersion {
		return fmt.Errorf("schema_version must be %d", CurrentSchemaVersion)
	}
	if msg.AggregateVersion < 1 {
		return errors.New("aggregate_version must be positive")
	}
	if strings.TrimSpace(msg.TemplateKey) == "" || msg.TemplateVersion < 1 {
		return errors.New("template_key and positive template_version are required")
	}
	if strings.TrimSpace(msg.Locale) == "" || len(msg.Locale) > 32 {
		return errors.New("locale must be 1 to 32 characters")
	}
	if msg.CreatedAt.IsZero() {
		return errors.New("created_at is required")
	}
	normalizedEmail, err := NormalizeAndValidateEmail(msg.RecipientEmail)
	if err != nil || normalizedEmail == "" {
		return errors.New("recipient_email must be a valid email address")
	}
	if msg.RecipientEmail != normalizedEmail {
		return errors.New("recipient_email must be normalized")
	}
	trimmed := bytes.TrimSpace(msg.Data)
	if len(msg.Data) > MaxNotificationBytes || len(trimmed) == 0 || trimmed[0] != '{' || !json.Valid(trimmed) {
		return errors.New("notification data must be a JSON object")
	}

	switch msg.NotificationType {
	case domain.NotificationTypeOrderConfirmedEmail:
		if msg.EventType != domain.EventInventoryReserved || msg.AggregateVersion != 5 {
			return errors.New("order.confirmed.email.v1 requires inventory.reserved at aggregate version 5")
		}
		if msg.TemplateKey != domain.NotificationTemplateOrderConfirmed {
			return errors.New("order.confirmed.email.v1 requires template_key order.confirmed")
		}
		var data domain.OrderConfirmedNotificationData
		if err := json.Unmarshal(trimmed, &data); err != nil {
			return fmt.Errorf("decode order.confirmed notification data: %w", err)
		}
		if !validUUID(data.OrderID) || data.OrderID != msg.OrderID || !validUUID(data.ReservationAttemptID) || data.Currency != "INR" || data.TotalPaise <= 0 {
			return errors.New("order.confirmed notification data requires matching order_id, reservation_attempt_id UUID, INR, and positive total_paise")
		}
	case domain.NotificationTypeOrderInventoryFailedEmail:
		if msg.EventType != domain.EventInventoryFailed || msg.AggregateVersion != 4 {
			return errors.New("order.failed.inventory.email.v1 requires inventory.failed at aggregate version 4")
		}
		if msg.TemplateKey != domain.NotificationTemplateOrderInventoryFailed {
			return errors.New("order.failed.inventory.email.v1 requires template_key order.failed.inventory")
		}
		var data domain.OrderInventoryFailedNotificationData
		if err := json.Unmarshal(trimmed, &data); err != nil {
			return fmt.Errorf("decode order.failed.inventory notification data: %w", err)
		}
		if !validUUID(data.OrderID) || data.OrderID != msg.OrderID || !validUUID(data.ReservationAttemptID) || strings.TrimSpace(data.FailureCode) == "" || len(data.FailureCode) > 100 {
			return errors.New("order.failed.inventory notification data requires matching order_id, reservation_attempt_id UUID, and bounded failure_code")
		}
	default:
		return fmt.Errorf("unsupported notification type %q", msg.NotificationType)
	}

	expectedID, err := domain.DeriveNotificationID(msg.OrderID, msg.AggregateVersion, msg.NotificationType)
	if err != nil {
		return err
	}
	if !strings.EqualFold(msg.NotificationID, expectedID) {
		return errors.New("notification_id does not match deterministic order/version/type identity")
	}
	return nil
}

func validUUID(value string) bool {
	if !uuidPattern.MatchString(value) {
		return false
	}
	compact := strings.ReplaceAll(value, "-", "")
	_, err := hex.DecodeString(compact)
	return err == nil
}
