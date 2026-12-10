package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

func consumeOne(ctx context.Context, db *sql.DB, client *redis.Client, name string, crashAfterCommit bool) error {
	if err := ensureConsumerGroup(ctx, client); err != nil {
		return err
	}
	claimed, _, err := client.XAutoClaim(ctx, &redis.XAutoClaimArgs{
		Stream: streamKey, Group: consumerGrp, MinIdle: 5 * time.Second,
		Start: "0-0", Count: 1, Consumer: name,
	}).Result()
	if err != nil && err != redis.Nil {
		return err
	}
	var messages []redis.XMessage
	if len(claimed) > 0 {
		messages = claimed
	} else {
		streams, readErr := client.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group: consumerGrp, Consumer: name, Streams: []string{streamKey, ">"}, Count: 1, Block: time.Second,
		}).Result()
		if readErr == redis.Nil {
			fmt.Println("stream empty; consumer has no new event")
			return nil
		}
		if readErr != nil {
			return readErr
		}
		for _, stream := range streams {
			messages = append(messages, stream.Messages...)
		}
	}
	for _, message := range messages {
		if err = handleStreamMessage(ctx, db, message); err != nil {
			return err
		}
		if crashAfterCommit {
			return errors.New("simulated process stop after the database commit and before XACK")
		}
		if err = client.XAck(ctx, streamKey, consumerGrp, message.ID).Err(); err != nil {
			return fmt.Errorf("database committed but stream acknowledgement failed: %w", err)
		}
		fmt.Printf("acked stream_message=%s event_id=%v\n", message.ID, message.Values["event_id"])
	}
	return nil
}

func handleStreamMessage(ctx context.Context, db *sql.DB, message redis.XMessage) error {
	encoded, ok := message.Values["payload"].(string)
	if !ok {
		return fmt.Errorf("stream message %s has no string payload", message.ID)
	}
	var event Event
	if err := json.Unmarshal([]byte(encoded), &event); err != nil {
		return fmt.Errorf("decode stream message %s: %w", message.ID, err)
	}
	if event.ID == "" || event.RequestID == "" || event.State == "" {
		return errors.New("event requires event_id, request_id and state")
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `INSERT IGNORE INTO consumer_inbox(consumer_name,event_id) VALUES(?,?)`, consumer, event.ID)
	if err != nil {
		return err
	}
	inserted, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if inserted == 1 {
		if _, err = tx.ExecContext(ctx, `INSERT INTO notification_results(event_id,request_id,outcome) VALUES(?,?,?)`, event.ID, event.RequestID, event.State); err != nil {
			return err
		}
		fmt.Printf("stored notification result event=%s request=%s outcome=%s\n", event.ID, event.RequestID, event.State)
	} else {
		fmt.Printf("duplicate event=%s already has a committed inbox record; skip business effect\n", event.ID)
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	return nil
}
