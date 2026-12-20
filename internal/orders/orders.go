package orders

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"vyshmarket/internal/api"
	"vyshmarket/internal/messaging"
	"vyshmarket/internal/service"
)

const schema = `
CREATE TABLE IF NOT EXISTS orders (
 id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
 user_id text NOT NULL,
 amount bigint NOT NULL CHECK (amount>0),
 description text NOT NULL,
 status text NOT NULL DEFAULT 'NEW' CHECK(status IN ('NEW','FINISHED','CANCELLED')),
 reason text NOT NULL DEFAULT '',
 created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS by_user ON orders(user_id,created_at DESC);
`

type Order struct {
	ID          string    `json:"id"`
	UserID      string    `json:"user_id"`
	Amount      int64     `json:"amount"`
	Description string    `json:"description"`
	Status      string    `json:"status"`
	Reason      string    `json:"reason,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
}

type store struct{ db *pgxpool.Pool }

func Run(ctx context.Context) error {
	return service.Run(ctx, schema, messaging.Results, messaging.Requests, setup)
}

func setup(_ context.Context, db *pgxpool.Pool, mux *http.ServeMux) messaging.Handler {
	s := store{db}
	mux.HandleFunc("POST /orders", api.WithUser(s.create))
	mux.HandleFunc("GET /orders", api.WithUser(s.list))
	mux.HandleFunc("GET /orders/{id}", api.WithUser(s.get))
	return s.complete
}

const columns = "id::text,user_id,amount,description,status,reason,created_at"

func scan(row pgx.Row) (Order, error) {
	var o Order
	err := row.Scan(&o.ID, &o.UserID, &o.Amount, &o.Description, &o.Status, &o.Reason, &o.CreatedAt)
	return o, err
}

func (s store) create(w http.ResponseWriter, r *http.Request, user string) {
	var input struct {
		Amount      int64  `json:"amount"`
		Description string `json:"description"`
	}
	if !api.Decode(w, r, &input) {
		return
	}
	desc := strings.TrimSpace(input.Description)
	if input.Amount <= 0 || input.Amount > api.MaxAmount || desc == "" || utf8.RuneCountInString(desc) > 500 || strings.ContainsRune(desc, 0) {
		api.Error(w, 400, "amount must be 1..1000000000000 and description must contain 1..500 characters")
		return
	}
	ctx := r.Context()
	var order Order
	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		var err error
		order, err = scan(tx.QueryRow(ctx, `INSERT INTO orders(user_id,amount,description)
   VALUES($1,$2,$3) RETURNING `+columns, user, input.Amount, desc))
		if err != nil {
			return err
		}
		return messaging.Enqueue(ctx, tx, order.ID, messaging.Request{OrderID: order.ID, UserID: user, Amount: order.Amount})
	})
	if err != nil {
		api.Unavailable(w, err)
		return
	}
	w.Header().Set("Location", "/orders/"+order.ID)
	api.JSON(w, 202, order)
}

func (s store) get(w http.ResponseWriter, r *http.Request, user string) {
	id := r.PathValue("id")
	if !api.OrderID.MatchString(id) {
		api.Error(w, 400, "invalid order id")
		return
	}
	o, err := scan(s.db.QueryRow(r.Context(), "SELECT "+columns+" FROM orders WHERE user_id=$1 AND id=$2", user, id))
	if errors.Is(err, pgx.ErrNoRows) {
		api.Error(w, 404, "order not found")
		return
	}
	if err != nil {
		api.Unavailable(w, err)
		return
	}
	api.JSON(w, 200, o)
}

func (s store) list(w http.ResponseWriter, r *http.Request, user string) {
	rows, err := s.db.Query(r.Context(), "SELECT "+columns+" FROM orders WHERE user_id=$1 ORDER BY created_at DESC,id", user)
	if err != nil {
		api.Unavailable(w, err)
		return
	}
	defer rows.Close()
	orders := []Order{}
	for rows.Next() {
		o, err := scan(rows)
		if err != nil {
			api.Unavailable(w, err)
			return
		}
		orders = append(orders, o)
	}
	if err := rows.Err(); err != nil {
		api.Unavailable(w, err)
		return
	}
	api.JSON(w, 200, orders)
}

func (s store) complete(ctx context.Context, id string, body []byte) error {
	var event messaging.Result
	if json.Unmarshal(body, &event) != nil || !event.Valid(id) {
		return messaging.Invalid
	}
	tag, err := s.db.Exec(ctx, "UPDATE orders SET status=$2,reason=$3 WHERE id=$1 AND status='NEW'", id, event.Status, event.Reason)
	if err != nil || tag.RowsAffected() == 1 {
		return err
	}
	// A matching terminal state means that only the previous ACK was lost.
	var same bool
	err = s.db.QueryRow(ctx, "SELECT status=$2 AND reason=$3 FROM orders WHERE id=$1", id, event.Status, event.Reason).Scan(&same)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && !same) {
		return messaging.Invalid
	}
	return err
}
