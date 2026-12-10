package main

import (
	"testing"
	"time"
)

func TestRetryDelayDoublesAndStopsAtCap(t *testing.T) {
	base, capDelay := 2*time.Second, 5*time.Minute
	want := []time.Duration{2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second}
	for attempt, maximum := range want {
		got, err := retryDelay(attempt+1, base, capDelay)
		minimum := maximum / 2
		if err != nil || got < minimum || got > maximum {
			t.Fatalf("attempt %d: got %s, %v; want %s..%s", attempt+1, got, err, minimum, maximum)
		}
	}
	got, err := retryDelay(10, base, 30*time.Second)
	if err != nil || got < 15*time.Second || got > 30*time.Second {
		t.Fatalf("capped jittered delay = %s, %v", got, err)
	}
}

func TestRetryDelayRejectsInvalidConfiguration(t *testing.T) {
	for _, test := range []struct {
		attempt int
		base    time.Duration
		cap     time.Duration
	}{{0, time.Second, time.Second}, {1, 0, time.Second}, {1, 2 * time.Second, time.Second}} {
		if _, err := retryDelay(test.attempt, test.base, test.cap); err == nil {
			t.Fatalf("accepted attempt=%d base=%s cap=%s", test.attempt, test.base, test.cap)
		}
	}
}
