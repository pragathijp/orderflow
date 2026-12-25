package domain

type InventoryReservationItem struct {
	LineNumber int64  `json:"line_number"`
	SKU        string `json:"sku"`
	Quantity   int64  `json:"quantity"`
}

type InventoryStock struct {
	SKU               string `json:"sku"`
	AvailableQuantity int64  `json:"available_quantity"`
	ReservedQuantity  int64  `json:"reserved_quantity"`
}

type InventoryReservationResult struct {
	OperationID string `json:"operation_id"`
	OrderID     string `json:"order_id"`
	Outcome     string `json:"outcome"`
	FailureCode string `json:"failure_code,omitempty"`
}

const (
	InventoryOutcomeSucceeded         = "SUCCEEDED"
	InventoryOutcomeInsufficientStock = "INSUFFICIENT_STOCK"
	InventoryFailureInsufficientStock = "insufficient_stock"
)

type InventoryReservedData struct {
	OrderID              string `json:"order_id"`
	ReservationAttemptID string `json:"reservation_attempt_id"`
}

type InventoryFailedData struct {
	OrderID              string `json:"order_id"`
	ReservationAttemptID string `json:"reservation_attempt_id"`
	FailureCode          string `json:"failure_code"`
}
