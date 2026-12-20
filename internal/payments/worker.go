package payments

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"time"

	"github.com/jackc/pgx/v5"

	"vyshmarket/internal/messaging"
)

func (s store) receive(ctx context.Context, id string, body []byte) error {
	var req messaging.Request
	if json.Unmarshal(body, &req) != nil || !req.Valid(id) {
		return messaging.Invalid
	}
	tag, err := s.db.Exec(ctx, `INSERT INTO inbox(order_id,user_id,amount) VALUES($1,$2,$3)
  ON CONFLICT(order_id) DO NOTHING`, id, req.UserID, req.Amount)
	if err != nil || tag.RowsAffected() == 1 {
		return err
	}
	var same bool
	err = s.db.QueryRow(ctx, "SELECT user_id=$2 AND amount=$3 FROM inbox WHERE order_id=$1", id, req.UserID, req.Amount).Scan(&same)
	if err == nil && !same {
		return messaging.Invalid
	}
	return err
}

func (s store) process(ctx context.Context) {
	for ctx.Err() == nil {
		work, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := pgx.BeginFunc(work, s.db, func(tx pgx.Tx) error { return payNext(work, tx) })
		cancel()
		if err == nil {
			continue
		}
		delay := 100 * time.Millisecond
		if !errors.Is(err, pgx.ErrNoRows) {
			log.Printf("payment transaction: %v", err)
			delay = time.Second
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

// The inbox lock, account change, result event and processed mark share one commit.
func payNext(ctx context.Context, tx pgx.Tx) error {
	var req messaging.Request
	err := tx.QueryRow(ctx, `SELECT order_id::text,user_id,amount FROM inbox
  WHERE processed_at IS NULL ORDER BY received_at LIMIT 1 FOR UPDATE SKIP LOCKED`).Scan(&req.OrderID, &req.UserID, &req.Amount)
	if err != nil {
		return err
	}

	var balance int64
	err = tx.QueryRow(ctx, "SELECT balance FROM accounts WHERE user_id=$1 FOR UPDATE", req.UserID).Scan(&balance)
	result := messaging.Result{OrderID: req.OrderID, Status: "CANCELLED"}
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		result.Reason = "account_missing"
	case err != nil:
		return err
	case balance < req.Amount:
		result.Reason = "insufficient_funds"
	default:
		if _, err = tx.Exec(ctx, "UPDATE accounts SET balance=balance-$2 WHERE user_id=$1", req.UserID, req.Amount); err != nil {
			return err
		}
		result.Status = "FINISHED"
	}
	if err = messaging.Enqueue(ctx, tx, req.OrderID, result); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, "UPDATE inbox SET processed_at=now() WHERE order_id=$1", req.OrderID)
	return err
}
