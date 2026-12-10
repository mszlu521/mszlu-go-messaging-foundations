package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/redis/go-redis/v9"
)

func openRedis(ctx context.Context) (*redis.Client, error) {
	options, err := redis.ParseURL("redis://127.0.0.1:6379/0")
	if url := getenv("REDIS_URL"); url != "" {
		options, err = redis.ParseURL(url)
	}
	if err != nil {
		return nil, fmt.Errorf("parse REDIS_URL: %w", err)
	}
	client := redis.NewClient(options)
	if err = client.Ping(ctx).Err(); err != nil {
		client.Close()
		return nil, fmt.Errorf("connect to Redis: %w", err)
	}
	return client, nil
}

func ensureConsumerGroup(ctx context.Context, client *redis.Client) error {
	err := client.XGroupCreateMkStream(ctx, streamKey, consumerGrp, "0").Err()
	if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		return err
	}
	return nil
}

func claimOutbox(ctx context.Context, db *sql.DB, owner string) (Event, []byte, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return Event{}, nil, err
	}
	defer tx.Rollback()
	var event Event
	var payload []byte
	err = tx.QueryRowContext(ctx, `SELECT event_id,payload FROM outbox_events
		WHERE ((state='pending' OR state='sending') AND available_at<=CURRENT_TIMESTAMP(6))
		   AND (lease_until IS NULL OR lease_until<CURRENT_TIMESTAMP(6))
		ORDER BY created_at LIMIT 1 FOR UPDATE SKIP LOCKED`).Scan(&event.ID, &payload)
	if errors.Is(err, sql.ErrNoRows) {
		return Event{}, nil, sql.ErrNoRows
	}
	if err != nil {
		return Event{}, nil, err
	}
	if err = json.Unmarshal(payload, &event); err != nil {
		return Event{}, nil, fmt.Errorf("decode outbox event %s: %w", event.ID, err)
	}
	if _, err = tx.ExecContext(ctx, `UPDATE outbox_events SET state='sending',attempts=attempts+1,
		lease_owner=?,lease_until=DATE_ADD(CURRENT_TIMESTAMP(6), INTERVAL 30 SECOND),
		available_at=DATE_ADD(CURRENT_TIMESTAMP(6), INTERVAL 30 SECOND) WHERE event_id=?`, owner, event.ID); err != nil {
		return Event{}, nil, err
	}
	if err = tx.Commit(); err != nil {
		return Event{}, nil, err
	}
	return event, payload, nil
}

func publishOnce(ctx context.Context, db *sql.DB, client *redis.Client, owner string, crashAfterPublish bool) error {
	event, payload, err := claimOutbox(ctx, db, owner)
	if errors.Is(err, sql.ErrNoRows) {
		fmt.Println("outbox empty; no event was claimed")
		return nil
	}
	if err != nil {
		return err
	}
	_, err = client.XAdd(ctx, &redis.XAddArgs{Stream: streamKey, Values: map[string]any{
		"event_id": event.ID, "payload": string(payload),
	}}).Result()
	if err != nil {
		result, retryErr := db.ExecContext(ctx, `UPDATE outbox_events SET state='pending',lease_owner='',lease_until=NULL,
			last_error=?,available_at=DATE_ADD(CURRENT_TIMESTAMP(6),INTERVAL 2 SECOND)
			WHERE event_id=? AND state='sending' AND lease_owner=? AND lease_until>CURRENT_TIMESTAMP(6)`, err.Error(), event.ID, owner)
		if retryErr != nil {
			return fmt.Errorf("publish event: %v; release outbox lease: %w", err, retryErr)
		}
		changed, retryErr := result.RowsAffected()
		if retryErr != nil || changed != 1 {
			return fmt.Errorf("publish event failed and relay lost its lease; event may be claimed by another relay: %w", err)
		}
		return fmt.Errorf("publish event %s: %w", event.ID, err)
	}
	fmt.Printf("published event=%s stream=%s\n", event.ID, streamKey)
	if crashAfterPublish {
		return errors.New("simulated process stop after Redis accepted the event and before MySQL recorded published_at")
	}
	result, err := db.ExecContext(ctx, `UPDATE outbox_events SET state='published',published_at=CURRENT_TIMESTAMP(6),
		lease_owner='',lease_until=NULL,available_at=CURRENT_TIMESTAMP(6),last_error=''
		WHERE event_id=? AND state='sending' AND lease_owner=? AND lease_until>CURRENT_TIMESTAMP(6)`, event.ID, owner)
	if err != nil {
		return err
	}
	changed, err := result.RowsAffected()
	if err != nil || changed != 1 {
		return errors.New("outbox publish result lost its lease; Redis may already contain the event")
	}
	return nil
}

func getenv(key string) string { return strings.TrimSpace(os.Getenv(key)) }
