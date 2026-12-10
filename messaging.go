package main

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	mathrand "math/rand/v2"
	"time"
)

const (
	streamKey   = "messaging-lab:refund-events"
	consumer    = "notification-worker"
	consumerGrp = "messaging-lab:notifications"
)

type RefundRequest struct {
	ID             string `json:"request_id"`
	IdempotencyKey string `json:"idempotency_key"`
	CustomerRef    string `json:"customer_ref"`
	AmountCents    int64  `json:"amount_cents"`
	Reason         string `json:"reason"`
}

type Job struct {
	ID        string
	RequestID string
	Attempts  int
	Max       int
	Owner     string
}

type Event struct {
	ID        string `json:"event_id"`
	RequestID string `json:"request_id"`
	State     string `json:"state"`
}

func newID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("create identifier: %w", err)
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	encoded := hex.EncodeToString(b[:])
	return encoded[:8] + "-" + encoded[8:12] + "-" + encoded[12:16] + "-" + encoded[16:20] + "-" + encoded[20:], nil
}

func retryDelay(attempt int, base, cap time.Duration) (time.Duration, error) {
	if attempt < 1 || base <= 0 || cap < base {
		return 0, errors.New("attempt must be positive and retry durations must satisfy 0 < base <= cap")
	}
	if attempt > 62 {
		return cap, nil
	}
	delay := base
	for i := 1; i < attempt && delay < cap; i++ {
		if delay > cap/2 {
			delay = cap
			break
		}
		delay *= 2
	}
	// Equal jitter keeps each retry away from zero while spreading workers over time.
	minimum := delay / 2
	return minimum + time.Duration(mathrand.Int64N(int64(delay-minimum)+1)), nil
}

func validRequest(r RefundRequest) error {
	if len(r.IdempotencyKey) < 1 || len(r.IdempotencyKey) > 120 {
		return errors.New("idempotency_key must contain 1..120 characters")
	}
	if len(r.CustomerRef) < 1 || len(r.CustomerRef) > 80 {
		return errors.New("customer_ref must contain 1..80 characters")
	}
	if r.AmountCents <= 0 {
		return errors.New("amount_cents must be positive")
	}
	if len(r.Reason) < 1 || len(r.Reason) > 500 {
		return errors.New("reason must contain 1..500 bytes")
	}
	return nil
}
