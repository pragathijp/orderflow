package pricingcontract

import "testing"

func TestIdempotencyKeyCanonicalizesItemOrderAndBindsContent(t *testing.T) {
	request := QuoteRequest{OrderID: "4a9ceaad-6e65-4c84-b716-0c2b9f46f390", PricingAttemptID: "57afcf98-7c9e-4b09-b1d0-0f5b587344ae", Currency: "INR", Items: []QuoteItem{{LineNumber: 2, SKU: "B", Quantity: 1}, {LineNumber: 1, SKU: "A", Quantity: 2}}}
	one, err := IdempotencyKey(request)
	if err != nil {
		t.Fatal(err)
	}
	request.Items[0], request.Items[1] = request.Items[1], request.Items[0]
	two, err := IdempotencyKey(request)
	if err != nil {
		t.Fatal(err)
	}
	if one != two {
		t.Fatalf("item order changed key: %q != %q", one, two)
	}
	request.Items[0].Quantity++
	three, err := IdempotencyKey(request)
	if err != nil {
		t.Fatal(err)
	}
	if one == three {
		t.Fatal("changed request retained key")
	}
}
