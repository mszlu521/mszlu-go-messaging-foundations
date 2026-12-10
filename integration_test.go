package main

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"
)

func TestWorkflowIntegration(t *testing.T) {
	if os.Getenv("MESSAGING_INTEGRATION") != "1" {
		t.Skip("set MESSAGING_INTEGRATION=1 to use the dedicated local MySQL and Redis course services")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	db, err := openDB(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	var databaseName string
	if err = db.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&databaseName); err != nil {
		t.Fatal(err)
	}
	if databaseName != "go_async_message_lab" {
		t.Fatalf("refuse integration test outside isolated course database: %q", databaseName)
	}
	var queuedBefore int
	if err = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM async_jobs WHERE state IN ('queued','running')`).Scan(&queuedBefore); err != nil {
		t.Fatal(err)
	}
	if queuedBefore != 0 {
		t.Fatalf("clear or finish existing course-lab work before integration test; pending jobs=%d", queuedBefore)
	}
	var unpublishedBefore int
	if err = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM outbox_events WHERE state<>'published'`).Scan(&unpublishedBefore); err != nil {
		t.Fatal(err)
	}
	if unpublishedBefore != 0 {
		t.Fatalf("finish existing course-lab outbox events before integration test; unpublished=%d", unpublishedBefore)
	}
	redisClient, err := openRedis(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = redisClient.Close() })
	if err = initSchema(ctx, db); err != nil {
		t.Fatal(err)
	}
	if err = ensureConsumerGroup(ctx, redisClient); err != nil {
		t.Fatal(err)
	}
	streamLength, err := redisClient.XLen(ctx, streamKey).Result()
	if err != nil {
		t.Fatal(err)
	}
	if streamLength != 0 {
		t.Fatalf("remove prior synthetic messages from the course-only stream before integration test; entries=%d", streamLength)
	}
	requestID, err := newID()
	if err != nil {
		t.Fatal(err)
	}
	requestKey, err := newID()
	if err != nil {
		t.Fatal(err)
	}
	eventIDs := []string{}
	messageIDs := []string{}
	t.Cleanup(func() {
		for _, id := range messageIDs {
			_ = redisClient.XDel(context.Background(), streamKey, id).Err()
		}
		_ = redisClient.XGroupDestroy(context.Background(), streamKey, consumerGrp).Err()
		_ = redisClient.Del(context.Background(), streamKey).Err()
		for _, id := range eventIDs {
			_, _ = db.Exec(`DELETE FROM notification_results WHERE event_id=?`, id)
			_, _ = db.Exec(`DELETE FROM consumer_inbox WHERE consumer_name=? AND event_id=?`, consumer, id)
			_, _ = db.Exec(`DELETE FROM outbox_events WHERE event_id=?`, id)
		}
		_, _ = db.Exec(`DELETE FROM async_jobs WHERE request_id=?`, requestID)
		_, _ = db.Exec(`DELETE FROM refund_requests WHERE request_id=?`, requestID)
		_, _ = db.Exec(`UPDATE queue_capacity SET active_jobs=(SELECT COUNT(*) FROM async_jobs WHERE state IN ('queued','running')) WHERE queue_name='refund-review'`)
	})

	jobID, created, err := submit(ctx, db, RefundRequest{ID: requestID, IdempotencyKey: requestKey, CustomerRef: "integration-customer", AmountCents: 12500, Reason: "synthetic integration request"})
	if err != nil || !created {
		t.Fatalf("first submit: job=%s created=%t err=%v", jobID, created, err)
	}
	otherID, err := newID()
	if err != nil {
		t.Fatal(err)
	}
	duplicateJob, duplicateCreated, err := submit(ctx, db, RefundRequest{ID: otherID, IdempotencyKey: requestKey, CustomerRef: "integration-customer", AmountCents: 999999, Reason: "must not overwrite original"})
	if err != nil || duplicateCreated || duplicateJob != jobID {
		t.Fatalf("duplicate submit: job=%s created=%t err=%v", duplicateJob, duplicateCreated, err)
	}
	if _, err = db.ExecContext(ctx, `UPDATE async_jobs SET state='running',attempts=1,lease_owner='integration-current',
		lease_until=DATE_ADD(CURRENT_TIMESTAMP(6),INTERVAL 30 SECOND) WHERE job_id=?`, jobID); err != nil {
		t.Fatal(err)
	}
	stale := Job{ID: jobID, RequestID: requestID, Attempts: 1, Max: 5, Owner: "integration-stale"}
	if err = processJob(ctx, db, stale, ""); err == nil || !strings.Contains(err.Error(), "lease expired or was replaced") {
		t.Fatalf("stale worker was not fenced: %v", err)
	}
	var staleState string
	var eventsBefore int
	if err = db.QueryRowContext(ctx, `SELECT state FROM refund_requests WHERE request_id=?`, requestID).Scan(&staleState); err != nil {
		t.Fatal(err)
	}
	if err = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM outbox_events WHERE aggregate_id=?`, requestID).Scan(&eventsBefore); err != nil {
		t.Fatal(err)
	}
	if staleState != "pending" || eventsBefore != 0 {
		t.Fatalf("stale worker changed request=%s or created outbox rows=%d", staleState, eventsBefore)
	}
	if _, err = db.ExecContext(ctx, `UPDATE async_jobs SET state='queued',attempts=0,lease_owner='',lease_until=NULL WHERE job_id=?`, jobID); err != nil {
		t.Fatal(err)
	}
	if err = workOnce(ctx, db, "integration-worker", "temporary"); err == nil || !strings.Contains(err.Error(), "class=transient") {
		t.Fatalf("transient worker failure = %v", err)
	}
	if _, err = db.ExecContext(ctx, `UPDATE async_jobs SET available_at=CURRENT_TIMESTAMP(6) WHERE job_id=?`, jobID); err != nil {
		t.Fatal(err)
	}
	if err = workOnce(ctx, db, "integration-worker-retry", ""); err != nil {
		t.Fatal(err)
	}
	var state, jobState string
	var attempts int
	if err = db.QueryRowContext(ctx, `SELECT r.state,j.state,j.attempts FROM refund_requests r JOIN async_jobs j USING(request_id) WHERE r.request_id=?`, requestID).Scan(&state, &jobState, &attempts); err != nil {
		t.Fatal(err)
	}
	if state != "approved" || jobState != "done" || attempts != 2 {
		t.Fatalf("request=%s job=%s attempts=%d", state, jobState, attempts)
	}
	var event Event
	var payload []byte
	if err = db.QueryRowContext(ctx, `SELECT event_id,payload FROM outbox_events WHERE aggregate_id=?`, requestID).Scan(&event.ID, &payload); err != nil {
		t.Fatal(err)
	}
	eventIDs = append(eventIDs, event.ID)
	if err = json.Unmarshal(payload, &event); err != nil {
		t.Fatal(err)
	}
	if err = publishOnce(ctx, db, redisClient, "integration-relay", true); err == nil || !strings.Contains(err.Error(), "simulated process stop") {
		t.Fatalf("relay failure injection = %v", err)
	}
	if _, err = db.ExecContext(ctx, `UPDATE outbox_events SET lease_until=DATE_SUB(CURRENT_TIMESTAMP(6),INTERVAL 1 SECOND),available_at=DATE_SUB(CURRENT_TIMESTAMP(6),INTERVAL 1 SECOND) WHERE event_id=?`, event.ID); err != nil {
		t.Fatal(err)
	}
	if err = publishOnce(ctx, db, redisClient, "integration-relay-recovered", false); err != nil {
		t.Fatal(err)
	}
	messages, err := redisClient.XRange(ctx, streamKey, "-", "+").Result()
	if err != nil {
		t.Fatal(err)
	}
	matching := 0
	for _, message := range messages {
		if message.Values["event_id"] == event.ID {
			matching++
			messageIDs = append(messageIDs, message.ID)
		}
	}
	if matching != 2 {
		t.Fatalf("event %s has %d stream entries; want 2", event.ID, matching)
	}
	if err = consumeOne(ctx, db, redisClient, "integration-consumer", true); err == nil || !strings.Contains(err.Error(), "before XACK") {
		t.Fatalf("consumer failure injection = %v", err)
	}
	if err = consumeOne(ctx, db, redisClient, "integration-consumer-next", false); err != nil {
		t.Fatal(err)
	}
	time.Sleep(5100 * time.Millisecond)
	if err = consumeOne(ctx, db, redisClient, "integration-consumer-recovery", false); err != nil {
		t.Fatal(err)
	}
	if pending, pendingErr := redisClient.XPending(ctx, streamKey, consumerGrp).Result(); pendingErr != nil || pending.Count != 0 {
		t.Fatalf("pending=%v err=%v", pending, pendingErr)
	}
	var inboxCount, resultCount int
	if err = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM consumer_inbox WHERE consumer_name=? AND event_id=?`, consumer, event.ID).Scan(&inboxCount); err != nil {
		t.Fatal(err)
	}
	if err = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM notification_results WHERE event_id=?`, event.ID).Scan(&resultCount); err != nil {
		t.Fatal(err)
	}
	if inboxCount != 1 || resultCount != 1 {
		t.Fatalf("inbox=%d business_results=%d; want both 1", inboxCount, resultCount)
	}
}
