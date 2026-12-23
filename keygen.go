package main
import (
    "crypto/sha256"
    "encoding/hex"
    "encoding/json"
    "fmt"
)
type QuoteItem struct {
    LineNumber int64 `json:"line_number"`
    SKU string `json:"sku"`
    Quantity int64 `json:"quantity"`
}
type QuoteRequest struct {
    OrderID string `json:"order_id"`
    PricingAttemptID string `json:"pricing_attempt_id"`
    Currency string `json:"currency"`
    Items []QuoteItem `json:"items"`
}
func main() {
    r := QuoteRequest{
        OrderID: "4a9ceaad-6e65-4c84-b716-0c2b9f46f390",
        PricingAttemptID: "57afcf98-7c9e-4b09-b1d0-0f5b587344ae",
        Currency: "INR",
        Items: []QuoteItem{{LineNumber: 1, SKU: "SAMPLE-TEA-001", Quantity: 2}},
    }
    b, _ := json.Marshal(r)
    h := sha256.Sum256(b)
    fmt.Println("pricing-attempt:" + r.PricingAttemptID + ":" + hex.EncodeToString(h[:]))
}
