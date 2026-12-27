package notificationcontract

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/pragathijp/orderflow/internal/domain"
)

func TestNormalizeAndValidateEmail(t *testing.T) {
	valid := []struct {
		input string
		want  string
	}{
		{"", ""},
		{"   ", ""},
		{"buyer@example.com", "buyer@example.com"},
		{"  Buyer.Tag+1@EXAMPLE.COM  ", "Buyer.Tag+1@example.com"},
		{"a@b.co", "a@b.co"},
	}
	for _, tc := range valid {
		got, err := NormalizeAndValidateEmail(tc.input)
		if err != nil {
			t.Fatalf("NormalizeAndValidateEmail(%q) unexpected error: %v", tc.input, err)
		}
		if got != tc.want {
			t.Fatalf("NormalizeAndValidateEmail(%q) = %q, want %q", tc.input, got, tc.want)
		}
	}

	invalid := []string{
		"cust-7",
		"Display Name <buyer@example.com>",
		"buyer@localhost",
		"buyer@.example.com",
		"buyer@example.com.",
		"buyer@example..com",
		"buyer@-example.com",
		"buyer@example-.com",
		"two words@example.com",
		"buyer\n@example.com",
		"a@b@example.com",
		strings.Repeat("a", 65) + "@example.com",
		strings.Repeat("a", 64) + "@" + strings.Repeat("b", 190) + ".com",
	}
	for _, input := range invalid {
		if got, err := NormalizeAndValidateEmail(input); err == nil {
			t.Fatalf("NormalizeAndValidateEmail(%q) succeeded with %q, want error", input, got)
		}
	}
}

func TestMarshalUnmarshalAndValidateConfirmedNotification(t *testing.T) {
	orderID := "3d598f9f-4f7c-42bd-8e69-25302e21f430"
	eventID := "163fc09c-a65d-4eeb-a333-6835bc00abcb"
	corrID := "4328cd35-caa2-4bc1-8b57-065e4c75c9d8"
	attemptID := "d8115f5f-8f46-4f18-bbde-7f476532bc15"
	nID, err := domain.DeriveNotificationID(orderID, 5, domain.NotificationTypeOrderConfirmedEmail)
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(domain.OrderConfirmedNotificationData{
		OrderID:              orderID,
		ReservationAttemptID: attemptID,
		Currency:             "INR",
		TotalPaise:           52400,
	})
	if err != nil {
		t.Fatal(err)
	}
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
	encoded, err := Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := Unmarshal(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if decoded.NotificationID != nID || decoded.RecipientEmail != "buyer@example.com" {
		t.Fatalf("unexpected decoded message: %#v", decoded)
	}

	// Trailing JSON must be rejected.
	if _, err := Unmarshal(append(append([]byte(nil), encoded...), []byte(" {}")...)); err == nil {
		t.Fatal("expected trailing JSON to fail")
	}
	// Mismatched deterministic ID must be rejected.
	badID := msg
	badID.NotificationID = "99999999-9999-4999-8999-999999999999"
	if _, err := Marshal(badID); err == nil {
		t.Fatal("expected mismatched notification_id to fail")
	}
	// Wrong event version must be rejected.
	badVersion := msg
	badVersion.AggregateVersion = 4
	badVersion.NotificationID, _ = domain.DeriveNotificationID(orderID, 4, domain.NotificationTypeOrderConfirmedEmail)
	if _, err := Marshal(badVersion); err == nil {
		t.Fatal("expected wrong aggregate_version to fail")
	}
	// Unnormalized email must be rejected.
	badEmail := msg
	badEmail.RecipientEmail = "buyer@EXAMPLE.COM"
	if _, err := Marshal(badEmail); err == nil {
		t.Fatal("expected unnormalized recipient_email to fail")
	}
}

func TestValidateInventoryFailedNotificationAndRoutingKeys(t *testing.T) {
	orderID := "3d598f9f-4f7c-42bd-8e69-25302e21f430"
	eventID := "163fc09c-a65d-4eeb-a333-6835bc00abcb"
	corrID := "4328cd35-caa2-4bc1-8b57-065e4c75c9d8"
	attemptID := "d8115f5f-8f46-4f18-bbde-7f476532bc15"
	nID, err := domain.DeriveNotificationID(orderID, 4, domain.NotificationTypeOrderInventoryFailedEmail)
	if err != nil {
		t.Fatal(err)
	}
	data, _ := json.Marshal(domain.OrderInventoryFailedNotificationData{
		OrderID:              orderID,
		ReservationAttemptID: attemptID,
		FailureCode:          domain.InventoryFailureInsufficientStock,
	})
	msg := domain.NotificationMessage{
		NotificationID:   nID,
		OrderID:          orderID,
		EventID:          eventID,
		EventType:        domain.EventInventoryFailed,
		AggregateVersion: 4,
		CorrelationID:    corrID,
		NotificationType: domain.NotificationTypeOrderInventoryFailedEmail,
		SchemaVersion:    1,
		TemplateKey:      domain.NotificationTemplateOrderInventoryFailed,
		TemplateVersion:  1,
		Locale:           domain.NotificationDefaultLocale,
		RecipientEmail:   "buyer@example.com",
		CreatedAt:        time.Now().UTC(),
		Data:             data,
	}
	if _, err := Marshal(msg); err != nil {
		t.Fatalf("unexpected validation error: %v", err)
	}

	confirmedKey, err := RoutingKeyForType(domain.NotificationTypeOrderConfirmedEmail)
	if err != nil || confirmedKey != domain.NotificationRoutingKeyOrderConfirmedEmail {
		t.Fatalf("confirmed routing key = (%q, %v)", confirmedKey, err)
	}
	failedKey, err := RoutingKeyForType(domain.NotificationTypeOrderInventoryFailedEmail)
	if err != nil || failedKey != domain.NotificationRoutingKeyOrderInventoryFailedEmail {
		t.Fatalf("failed routing key = (%q, %v)", failedKey, err)
	}
	if _, err := RoutingKeyForType("unknown.type"); err == nil {
		t.Fatal("expected unsupported notification type to fail")
	}
}
