package main

import (
	"strings"
	"testing"
)

func TestRefundRequestValidation(t *testing.T) {
	request := RefundRequest{IdempotencyKey: "refund-form-77", CustomerRef: "customer-demo-17", AmountCents: 12500, Reason: "duplicate charge"}
	if err := validRequest(request); err != nil {
		t.Fatal(err)
	}
	request.AmountCents = 0
	if err := validRequest(request); err == nil || !strings.Contains(err.Error(), "amount_cents") {
		t.Fatalf("zero amount error = %v", err)
	}
}

func TestIdentifiersAreUniqueUUIDs(t *testing.T) {
	first, err := newID()
	if err != nil {
		t.Fatal(err)
	}
	second, err := newID()
	if err != nil {
		t.Fatal(err)
	}
	if first == second || len(first) != 36 || first[14] != '4' {
		t.Fatalf("unexpected IDs %q and %q", first, second)
	}
}
