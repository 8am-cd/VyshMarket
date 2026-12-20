package messaging

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
)

type Handler func(context.Context, string, []byte) error
type session func(context.Context, *amqp.Channel) error

func Run(ctx context.Context, url string, db *pgxpool.Pool, input, output string, handle Handler) {
	// Keep consumption independent of publisher flow control.
	go reconnect(ctx, url, input, consumer(input, handle))
	go reconnect(ctx, url, output, publisher(output, db))
}

func reconnect(ctx context.Context, url, queue string, run session) {
	for ctx.Err() == nil {
		err := connect(ctx, url, queue, run)
		if ctx.Err() != nil {
			return
		}
		log.Printf("%s: reconnecting after %v", queue, err)
		wait(ctx, time.Second)
	}
}

func connect(ctx context.Context, url, queue string, run session) error {
	c, err := amqp.DialConfig(url, amqp.Config{Heartbeat: 10 * time.Second, Dial: amqp.DefaultDial(5 * time.Second)})
	if err != nil {
		return err
	}
	defer func() { c.CloseDeadline(time.Now().Add(2 * time.Second)) }()
	ch, err := c.Channel()
	if err != nil {
		return err
	}
	dead := queue + ".invalid"
	if _, err = ch.QueueDeclare(dead, true, false, false, false, nil); err != nil {
		return err
	}
	args := amqp.Table{"x-dead-letter-exchange": "", "x-dead-letter-routing-key": dead, "x-queue-type": "classic"}
	if _, err = ch.QueueDeclare(queue, true, false, false, false, args); err != nil {
		return err
	}
	log.Printf("connected to %s", queue)
	return run(ctx, ch)
}

func consumer(queue string, handle Handler) session {
	return func(ctx context.Context, ch *amqp.Channel) error {
		if err := ch.Qos(16, 0, false); err != nil {
			return err
		}
		deliveries, err := ch.Consume(queue, "", false, false, false, false, nil)
		if err != nil {
			return err
		}
		for {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case d, ok := <-deliveries:
				if !ok {
					return amqp.ErrClosed
				}
				work, cancel := context.WithTimeout(ctx, 5*time.Second)
				err := handle(work, d.MessageId, d.Body)
				cancel()
				switch {
				case errors.Is(err, Invalid):
					log.Printf("rejecting invalid message %q on %s", d.MessageId, queue)
					if err := d.Reject(false); err != nil {
						return err
					}
				case err != nil:
					// Closing without ACK puts outstanding deliveries back on the queue.
					return err
				default:
					if err := d.Ack(false); err != nil {
						return err
					}
				}
			}
		}
	}
}

func publisher(queue string, db *pgxpool.Pool) session {
	return func(ctx context.Context, ch *amqp.Channel) error {
		if err := ch.Confirm(false); err != nil {
			return err
		}
		returns := ch.NotifyReturn(make(chan amqp.Return, 1))
		for ctx.Err() == nil {
			if ch.IsClosed() {
				return amqp.ErrClosed
			}
			work, cancel := context.WithTimeout(ctx, 8*time.Second)
			err := pgx.BeginFunc(work, db, func(tx pgx.Tx) error {
				var id string
				var body []byte
				err := tx.QueryRow(work, `SELECT order_id::text,payload FROM outbox
     WHERE sent_at IS NULL ORDER BY created_at LIMIT 1 FOR UPDATE SKIP LOCKED`).Scan(&id, &body)
				if err != nil {
					return err
				}
				msg := amqp.Publishing{DeliveryMode: amqp.Persistent, ContentType: "application/json", MessageId: id, Body: body}
				confirmation, err := ch.PublishWithDeferredConfirm("", queue, true, false, msg)
				if err != nil {
					return err
				}
				ack, err := confirmation.WaitContext(work)
				if err != nil {
					return err
				}
				if !ack {
					return errors.New("negative publisher confirmation")
				}
				// One outstanding publish. RabbitMQ sends basic.return before its confirm.
				select {
				case ret := <-returns:
					return fmt.Errorf("unroutable event %s: %s", id, ret.ReplyText)
				default:
				}
				_, err = tx.Exec(work, "UPDATE outbox SET sent_at=now() WHERE order_id=$1", id)
				return err
			})
			cancel()
			if errors.Is(err, pgx.ErrNoRows) {
				wait(ctx, 100*time.Millisecond)
				continue
			}
			if err != nil {
				return err
			}
		}
		return ctx.Err()
	}
}

func wait(ctx context.Context, delay time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(delay):
	}
}
