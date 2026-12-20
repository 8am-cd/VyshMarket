package payments

import (
	"context"
	"errors"
	"net/http"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"vyshmarket/internal/api"
	"vyshmarket/internal/messaging"
	"vyshmarket/internal/service"
)

const schema = `
CREATE TABLE IF NOT EXISTS accounts (
 user_id text PRIMARY KEY,
 balance bigint NOT NULL DEFAULT 0 CHECK(balance>=0)
);
CREATE TABLE IF NOT EXISTS inbox (
 order_id uuid PRIMARY KEY,
 user_id text NOT NULL,
 amount bigint NOT NULL CHECK(amount>0),
 received_at timestamptz NOT NULL DEFAULT now(),
 processed_at timestamptz
);
CREATE INDEX IF NOT EXISTS pending_inbox ON inbox(received_at) WHERE processed_at IS NULL;
`

type store struct{ db *pgxpool.Pool }

func Run(ctx context.Context) error {
	return service.Run(ctx, schema, messaging.Requests, messaging.Results, setup)
}

func setup(ctx context.Context, db *pgxpool.Pool, mux *http.ServeMux) messaging.Handler {
	s := store{db}
	mux.HandleFunc("POST /accounts", api.WithUser(s.create))
	mux.HandleFunc("GET /accounts/balance", api.WithUser(s.balance))
	mux.HandleFunc("POST /accounts/top-up", api.WithUser(s.topUp))
	go s.process(ctx)
	return s.receive
}

type account struct {
	UserID  string `json:"user_id"`
	Balance int64  `json:"balance"`
}

func (s store) create(w http.ResponseWriter, r *http.Request, user string) {
	tag, err := s.db.Exec(r.Context(), "INSERT INTO accounts(user_id) VALUES($1) ON CONFLICT DO NOTHING", user)
	if err != nil {
		api.Unavailable(w, err)
		return
	}
	if tag.RowsAffected() == 0 {
		api.Error(w, 409, "account already exists")
		return
	}
	api.JSON(w, 201, account{user, 0})
}

func (s store) balance(w http.ResponseWriter, r *http.Request, user string) {
	var balance int64
	err := s.db.QueryRow(r.Context(), "SELECT balance FROM accounts WHERE user_id=$1", user).Scan(&balance)
	if errors.Is(err, pgx.ErrNoRows) {
		api.Error(w, 404, "account not found")
		return
	}
	if err != nil {
		api.Unavailable(w, err)
		return
	}
	api.JSON(w, 200, account{user, balance})
}

func (s store) topUp(w http.ResponseWriter, r *http.Request, user string) {
	var input struct {
		Amount int64 `json:"amount"`
	}
	if !api.Decode(w, r, &input) {
		return
	}
	if input.Amount <= 0 || input.Amount > api.MaxAmount {
		api.Error(w, 400, "amount must be 1..1000000000000")
		return
	}
	var balance int64
	err := s.db.QueryRow(r.Context(), `UPDATE accounts SET balance=balance+$2
  WHERE user_id=$1 AND balance<=9223372036854775807-$2::bigint RETURNING balance`, user, input.Amount).Scan(&balance)
	if errors.Is(err, pgx.ErrNoRows) {
		var exists bool
		err = s.db.QueryRow(r.Context(), "SELECT EXISTS(SELECT 1 FROM accounts WHERE user_id=$1)", user).Scan(&exists)
		if err != nil {
			api.Unavailable(w, err)
			return
		}
		if exists {
			api.Error(w, 409, "balance limit exceeded")
		} else {
			api.Error(w, 404, "account not found")
		}
		return
	}
	if err != nil {
		api.Unavailable(w, err)
		return
	}
	api.JSON(w, 200, account{user, balance})
}
