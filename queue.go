package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

func submit(ctx context.Context, db *sql.DB, request RefundRequest) (string, bool, error) {
	if err := validRequest(request); err != nil {
		return "", false, err
	}
	if request.ID == "" {
		id, err := newID()
		if err != nil {
			return "", false, err
		}
		request.ID = id
	}
	jobID, err := newID()
	if err != nil {
		return "", false, err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return "", false, err
	}
	defer tx.Rollback()
	var active, maximum int
	err = tx.QueryRowContext(ctx, `SELECT active_jobs,max_pending FROM queue_capacity
		WHERE queue_name='refund-review' FOR UPDATE`).Scan(&active, &maximum)
	if err != nil {
		return "", false, err
	}
	var actualID string
	err = tx.QueryRowContext(ctx, `SELECT request_id FROM refund_requests WHERE idempotency_key=? FOR UPDATE`, request.IdempotencyKey).Scan(&actualID)
	if err == nil {
		if err = tx.QueryRowContext(ctx, `SELECT job_id FROM async_jobs WHERE request_id=?`, actualID).Scan(&jobID); err != nil {
			return "", false, err
		}
		if err = tx.Commit(); err != nil {
			return "", false, err
		}
		return jobID, false, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return "", false, err
	}
	if active >= maximum {
		return "", false, fmt.Errorf("refund-review queue is full: %d/%d active jobs; retry after workers finish", active, maximum)
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO refund_requests
		(request_id,idempotency_key,customer_ref,amount_cents,reason) VALUES(?,?,?,?,?)`,
		request.ID, request.IdempotencyKey, request.CustomerRef, request.AmountCents, request.Reason); err != nil {
		return "", false, err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO async_jobs(job_id,request_id) VALUES(?,?)`, jobID, request.ID); err != nil {
		return "", false, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE queue_capacity SET active_jobs=active_jobs+1 WHERE queue_name='refund-review'`); err != nil {
		return "", false, err
	}
	if err = tx.Commit(); err != nil {
		return "", false, err
	}
	return jobID, true, nil
}

func claimJob(ctx context.Context, db *sql.DB, owner string, lease time.Duration) (Job, error) {
	if owner == "" || lease <= 0 {
		return Job{}, errors.New("worker owner and positive lease duration are required")
	}
	if err := deadLetterExpiredJobs(ctx, db); err != nil {
		return Job{}, err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return Job{}, err
	}
	defer tx.Rollback()
	var job Job
	err = tx.QueryRowContext(ctx, `SELECT job_id,request_id,attempts,max_attempts
		FROM async_jobs
		WHERE (state='queued' AND available_at<=CURRENT_TIMESTAMP(6))
		   OR (state='running' AND lease_until<CURRENT_TIMESTAMP(6))
		ORDER BY available_at,created_at
		LIMIT 1 FOR UPDATE SKIP LOCKED`).Scan(&job.ID, &job.RequestID, &job.Attempts, &job.Max)
	if errors.Is(err, sql.ErrNoRows) {
		return Job{}, sql.ErrNoRows
	}
	if err != nil {
		return Job{}, err
	}
	job.Attempts++
	job.Owner = owner
	_, err = tx.ExecContext(ctx, `UPDATE async_jobs
		SET state='running',attempts=?,lease_owner=?,lease_until=DATE_ADD(CURRENT_TIMESTAMP(6), INTERVAL ? MICROSECOND)
		WHERE job_id=?`, job.Attempts, owner, lease.Microseconds(), job.ID)
	if err != nil {
		return Job{}, err
	}
	if err = tx.Commit(); err != nil {
		return Job{}, err
	}
	return job, nil
}

func deadLetterExpiredJobs(ctx context.Context, db *sql.DB) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `SELECT job_id FROM async_jobs
		WHERE state='running' AND lease_until<CURRENT_TIMESTAMP(6) AND attempts>=max_attempts
		FOR UPDATE SKIP LOCKED`)
	if err != nil {
		return err
	}
	ids := make([]string, 0)
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			rows.Close()
			return err
		}
		ids = append(ids, id)
	}
	if err = rows.Err(); err != nil {
		rows.Close()
		return err
	}
	if err = rows.Close(); err != nil {
		return err
	}
	for _, id := range ids {
		if _, err = tx.ExecContext(ctx, `UPDATE async_jobs SET state='dead',lease_owner='',lease_until=NULL,
			last_error='worker lease expired after the final allowed attempt' WHERE job_id=?`, id); err != nil {
			return err
		}
	}
	if len(ids) > 0 {
		if _, err = tx.ExecContext(ctx, `UPDATE queue_capacity SET active_jobs=GREATEST(active_jobs-?,0)
			WHERE queue_name='refund-review'`, len(ids)); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func processJob(ctx context.Context, db *sql.DB, job Job, failMode string) error {
	if failMode != "" {
		return failJob(ctx, db, job, failMode, failMode != "permanent")
	}
	var request RefundRequest
	err := db.QueryRowContext(ctx, `SELECT request_id,idempotency_key,customer_ref,amount_cents,reason
		FROM refund_requests WHERE request_id=?`, job.RequestID).Scan(
		&request.ID, &request.IdempotencyKey, &request.CustomerRef, &request.AmountCents, &request.Reason)
	if err != nil {
		return failJob(ctx, db, job, "load request: "+err.Error(), true)
	}
	state, note := "approved", "合成规则允许进入退款复核队列"
	if request.AmountCents > 500000 {
		state, note = "rejected", "金额超过本地实验规则上限，需要人工复核"
	}
	eventID, err := newID()
	if err != nil {
		return failJob(ctx, db, job, "create event id: "+err.Error(), true)
	}
	payload, err := json.Marshal(Event{ID: eventID, RequestID: request.ID, State: state})
	if err != nil {
		return err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var owner string
	err = tx.QueryRowContext(ctx, `SELECT lease_owner FROM async_jobs
		WHERE job_id=? AND state='running' AND lease_owner=? AND lease_until>CURRENT_TIMESTAMP(6) FOR UPDATE`, job.ID, job.Owner).Scan(&owner)
	if errors.Is(err, sql.ErrNoRows) {
		return errors.New("worker lease expired or was replaced; result was not committed")
	}
	if err != nil {
		return err
	}
	if owner != job.Owner {
		return errors.New("worker lease expired or was replaced; result was not committed")
	}
	if _, err = tx.ExecContext(ctx, `UPDATE refund_requests SET state=?,result_note=?
		WHERE request_id=?`, state, note, request.ID); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO outbox_events(event_id,aggregate_id,event_type,payload)
		VALUES(?,?,?,?)`, eventID, request.ID, "refund.reviewed", payload); err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `UPDATE async_jobs SET state='done',lease_owner='',lease_until=NULL,last_error=''
		WHERE job_id=? AND state='running' AND lease_owner=?`, job.ID, job.Owner)
	if err != nil {
		return err
	}
	changed, err := result.RowsAffected()
	if err != nil || changed != 1 {
		return errors.New("job completion lost its lease")
	}
	if _, err = tx.ExecContext(ctx, `UPDATE queue_capacity SET active_jobs=active_jobs-1
		WHERE queue_name='refund-review' AND active_jobs>0`); err != nil {
		return err
	}
	return tx.Commit()
}

func failJob(ctx context.Context, db *sql.DB, job Job, reason string, retryable bool) error {
	if len(reason) > 900 {
		reason = reason[:900]
	}
	state, delay := "queued", 2*time.Second
	if !retryable || job.Attempts >= job.Max {
		state, delay = "dead", 0
	} else {
		var err error
		delay, err = retryDelay(job.Attempts, 2*time.Second, 5*time.Minute)
		if err != nil {
			return err
		}
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `UPDATE async_jobs
		SET state=?,available_at=DATE_ADD(CURRENT_TIMESTAMP(6), INTERVAL ? MICROSECOND),lease_owner='',lease_until=NULL,last_error=?
		WHERE job_id=? AND state='running' AND lease_owner=? AND lease_until>CURRENT_TIMESTAMP(6)`, state, delay.Microseconds(), reason, job.ID, job.Owner)
	if err != nil {
		return err
	}
	changed, err := result.RowsAffected()
	if err != nil || changed != 1 {
		return errors.New("failed job update lost its lease")
	}
	if state == "dead" {
		if _, err = tx.ExecContext(ctx, `UPDATE queue_capacity SET active_jobs=active_jobs-1
			WHERE queue_name='refund-review' AND active_jobs>0`); err != nil {
			return err
		}
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	class := "transient"
	if !retryable {
		class = "permanent"
	}
	return fmt.Errorf("job %s failed on attempt %d; class=%s; state=%s; retry_after=%s: %s", job.ID, job.Attempts, class, state, delay, reason)
}

func workOnce(ctx context.Context, db *sql.DB, owner, failMode string) error {
	job, err := claimJob(ctx, db, owner, 30*time.Second)
	if errors.Is(err, sql.ErrNoRows) {
		fmt.Println("queue empty; no job was claimed")
		return nil
	}
	if err != nil {
		return err
	}
	fmt.Printf("claimed job=%s request=%s attempt=%d/%d owner=%s\n", job.ID, job.RequestID, job.Attempts, job.Max, job.Owner)
	if err = processJob(ctx, db, job, failMode); err != nil {
		return err
	}
	fmt.Printf("completed job=%s; refund result and outbox event committed together\n", job.ID)
	return nil
}
