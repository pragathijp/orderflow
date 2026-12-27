package domain

import (
	"regexp"
	"strings"
	"testing"
)

func TestDeriveNotificationIDIsDeterministicAndUnique(t *testing.T) {
	uuidV5Pattern := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-5[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

	orderID := "3D598F9F-4F7C-42BD-8E69-25302E21F430"
	first, err := DeriveNotificationID(orderID, 5, NotificationTypeOrderConfirmedEmail)
	if err != nil {
		t.Fatal(err)
	}
	if !uuidV5Pattern.MatchString(first) {
		t.Fatalf("derived ID %q is not a valid lowercase UUID v5", first)
	}
	second, err := DeriveNotificationID(strings.ToLower(orderID), 5, NotificationTypeOrderConfirmedEmail)
	if err != nil {
		t.Fatal(err)
	}
	if first != second {
		t.Fatalf("derived ID is not stable across case normalization: %q != %q", first, second)
	}

	otherVersion, err := DeriveNotificationID(orderID, 4, NotificationTypeOrderConfirmedEmail)
	if err != nil {
		t.Fatal(err)
	}
	if otherVersion == first {
		t.Fatal("different aggregate versions must produce different notification IDs")
	}

	otherType, err := DeriveNotificationID(orderID, 5, NotificationTypeOrderInventoryFailedEmail)
	if err != nil {
		t.Fatal(err)
	}
	if otherType == first {
		t.Fatal("different notification types must produce different notification IDs")
	}

	otherOrder, err := DeriveNotificationID("c9554e2a-e25c-4ba4-a797-ef12032e201d", 5, NotificationTypeOrderConfirmedEmail)
	if err != nil {
		t.Fatal(err)
	}
	if otherOrder == first {
		t.Fatal("different order IDs must produce different notification IDs")
	}
}

func TestDeriveNotificationIDRejectsInvalidInputs(t *testing.T) {
	for _, tc := range []struct {
		name    string
		orderID string
		version int64
		nType   string
	}{
		{"empty order id", "", 5, NotificationTypeOrderConfirmedEmail},
		{"zero version", "3d598f9f-4f7c-42bd-8e69-25302e21f430", 0, NotificationTypeOrderConfirmedEmail},
		{"negative version", "3d598f9f-4f7c-42bd-8e69-25302e21f430", -1, NotificationTypeOrderConfirmedEmail},
		{"empty type", "3d598f9f-4f7c-42bd-8e69-25302e21f430", 5, "  "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := DeriveNotificationID(tc.orderID, tc.version, tc.nType); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}
