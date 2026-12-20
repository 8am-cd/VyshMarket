package messaging

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"

	"vyshmarket/internal/api"
)

const (
	Requests = "payments.requested.v1"
	Results  = "payments.completed.v1"
)

var Invalid = errors.New("invalid event")

type Request struct {
	OrderID string `json:"order_id"`
	UserID  string `json:"user_id"`
	Amount  int64  `json:"amount"`
}

func (r Request) Valid(id string) bool {
	return r.OrderID == id && api.OrderID.MatchString(id) && api.UserID.MatchString(r.UserID) && r.Amount > 0 && r.Amount <= api.MaxAmount
}

type Result struct {
	OrderID string `json:"order_id"`
	Status  string `json:"status"`
	Reason  string `json:"reason,omitempty"`
}

func (r Result) Valid(id string) bool {
	if r.OrderID != id || !api.OrderID.MatchString(id) {
		return false
	}
	return (r.Status == "FINISHED" && r.Reason == "") || (r.Status == "CANCELLED" && (r.Reason == "account_missing" || r.Reason == "insufficient_funds"))
}

// Each service owns a separate database and publishes one event per order.
const Schema = `
CREATE TABLE IF NOT EXISTS outbox (
 order_id uuid PRIMARY KEY,
 payload jsonb NOT NULL,
 created_at timestamptz NOT NULL DEFAULT now(),
 sent_at timestamptz
);
CREATE INDEX IF NOT EXISTS pending_outbox ON outbox(created_at) WHERE sent_at IS NULL;
`

func Enqueue(ctx context.Context, tx pgx.Tx, id string, event any) error {
	data, err := json.Marshal(event)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, "INSERT INTO outbox(order_id,payload) VALUES ($1,$2)", id, data)
	return err
}
