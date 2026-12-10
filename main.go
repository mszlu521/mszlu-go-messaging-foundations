package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"
)

func main() {
	command := flag.String("command", "", "check-db, init, submit, work-once, complete-job, status, capacity, dead, dispatch-once, consume-once")
	key := flag.String("idempotency-key", "", "unique key supplied by the request caller")
	customer := flag.String("customer", "customer-demo-17", "synthetic customer reference")
	amount := flag.Int64("amount-cents", 12500, "refund amount in integer cents")
	reason := flag.String("reason", "重复扣款，等待人工核对", "synthetic refund reason")
	requestID := flag.String("request-id", "", "request identifier to display")
	jobID := flag.String("job-id", "", "running job to complete under the supplied lease owner")
	worker := flag.String("worker", "", "unique process/worker label")
	fail := flag.String("fail-mode", "", "empty for success, temporary to exercise retry")
	crashPublish := flag.Bool("simulate-stop-after-publish", false, "stop after Redis accepts an event but before MySQL marks it published")
	crashConsume := flag.Bool("simulate-stop-after-commit", false, "stop after the inbox transaction but before XACK")
	flag.Parse()
	if err := run(*command, *key, *customer, *amount, *reason, *requestID, *jobID, *worker, *fail, *crashPublish, *crashConsume); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(command, key, customer string, amount int64, reason, requestID, jobID, worker, failMode string, crashPublish, crashConsume bool) error {
	switch command {
	case "check-db", "init", "submit", "work-once", "complete-job", "status", "capacity", "dead", "dispatch-once", "consume-once":
	default:
		return fmt.Errorf("unknown command %q", command)
	}
	if command != "init" {
		if command == "submit" && key == "" {
			return fmt.Errorf("-idempotency-key is required")
		}
		if command == "status" && requestID == "" {
			return fmt.Errorf("-request-id is required")
		}
		if command == "complete-job" && (jobID == "" || worker == "") {
			return fmt.Errorf("-job-id and -worker are required")
		}
		if (command == "work-once" || command == "dispatch-once" || command == "consume-once") && worker == "" {
			worker = fmt.Sprintf("worker-%d", os.Getpid())
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	db, err := openDB(ctx)
	if err != nil {
		return err
	}
	defer db.Close()
	if command == "check-db" {
		fmt.Println("MySQL connection ready")
		return nil
	}
	if command == "dispatch-once" || command == "consume-once" {
		client, redisErr := openRedis(ctx)
		if redisErr != nil {
			return redisErr
		}
		defer client.Close()
		if command == "dispatch-once" {
			return publishOnce(ctx, db, client, worker, crashPublish)
		}
		return consumeOne(ctx, db, client, worker, crashConsume)
	}
	if command == "init" {
		if err = initSchema(ctx, db); err != nil {
			return err
		}
		client, redisErr := openRedis(ctx)
		if redisErr != nil {
			return redisErr
		}
		defer client.Close()
		if err = ensureConsumerGroup(ctx, client); err != nil {
			return err
		}
		fmt.Println("course tables are ready; Redis Streams consumer group is ready")
		return nil
	}
	switch command {
	case "submit":
		if key == "" {
			return fmt.Errorf("-idempotency-key is required")
		}
		requestID, err = newID()
		if err != nil {
			return err
		}
		jobID, created, err := submit(ctx, db, RefundRequest{
			ID: requestID, IdempotencyKey: key, CustomerRef: customer,
			AmountCents: amount, Reason: reason,
		})
		if err != nil {
			return err
		}
		if created {
			fmt.Printf("request accepted request=%s job=%s state=queued\n", requestID, jobID)
		} else {
			fmt.Printf("duplicate request returned existing job=%s; no second refund request was created\n", jobID)
		}
		return nil
	case "work-once":
		if worker == "" {
			worker = fmt.Sprintf("worker-%d", os.Getpid())
		}
		return workOnce(ctx, db, worker, failMode)
	case "complete-job":
		var job Job
		err = db.QueryRowContext(ctx, `SELECT job_id,request_id,attempts,max_attempts
			FROM async_jobs WHERE job_id=? AND state='running'`, jobID).Scan(&job.ID, &job.RequestID, &job.Attempts, &job.Max)
		if err != nil {
			return fmt.Errorf("load running job %s: %w", jobID, err)
		}
		job.Owner = worker
		return processJob(ctx, db, job, failMode)
	case "status":
		if requestID == "" {
			return fmt.Errorf("-request-id is required")
		}
		var state, resultNote, jobState, lastError string
		var attempts, max int
		err = db.QueryRowContext(ctx, `SELECT r.state,r.result_note,j.state,j.attempts,j.max_attempts,j.last_error
			FROM refund_requests r JOIN async_jobs j USING(request_id) WHERE r.request_id=?`, requestID).
			Scan(&state, &resultNote, &jobState, &attempts, &max, &lastError)
		if err != nil {
			return err
		}
		fmt.Printf("request=%s result=%s job=%s attempts=%d/%d note=%q last_error=%q\n", requestID, state, jobState, attempts, max, resultNote, lastError)
		return nil
	case "dead":
		rows, queryErr := db.QueryContext(ctx, `SELECT job_id,request_id,attempts,last_error,updated_at
			FROM async_jobs WHERE state='dead' ORDER BY updated_at DESC LIMIT 20`)
		if queryErr != nil {
			return queryErr
		}
		defer rows.Close()
		for rows.Next() {
			var id, request, lastError string
			var attempts int
			var updated time.Time
			if err = rows.Scan(&id, &request, &attempts, &lastError, &updated); err != nil {
				return err
			}
			fmt.Printf("job=%s request=%s attempts=%d updated=%s error=%q\n", id, request, attempts, updated.Format(time.RFC3339), lastError)
		}
		return rows.Err()
	case "capacity":
		var active, maximum int
		if err = db.QueryRowContext(ctx, `SELECT active_jobs,max_pending FROM queue_capacity WHERE queue_name='refund-review'`).Scan(&active, &maximum); err != nil {
			return err
		}
		fmt.Printf("refund-review active=%d limit=%d available=%d\n", active, maximum, maximum-active)
		return nil
	}
	return nil
}
