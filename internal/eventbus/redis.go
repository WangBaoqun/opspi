package eventbus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	streamMaxLen      = 1000
	streamTTL         = 24 * time.Hour
	decisionKeyTTL    = 1 * time.Hour
	xreadBlockTimeout = 2 * time.Second
)

// RedisBus is the production Redis Stream + Pub/Sub EventBus supporting multi-instance
// SSE Last-Event-ID replay and cross-instance approval wakeup.
type RedisBus struct {
	rdb *redis.Client
}

func NewRedisBus(ctx context.Context, addr, password string, db int) (*RedisBus, error) {
	rdb := redis.NewClient(&redis.Options{
		Addr:     addr,
		Password: password,
		DB:       db,
	})
	if err := rdb.Ping(ctx).Err(); err != nil {
		_ = rdb.Close()
		return nil, fmt.Errorf("redis ping: %w", err)
	}
	return &RedisBus{rdb: rdb}, nil
}

func streamKey(incidentID string) string      { return "opspi:events:" + incidentID }
func approvalChannel(approvalID string) string { return "opspi:approval:ch:" + approvalID }
func approvalResKey(approvalID string) string  { return "opspi:approval:res:" + approvalID }

func (r *RedisBus) Publish(ctx context.Context, incidentID string, ev StreamEvent) (StreamEvent, error) {
	ev.IncidentID = incidentID
	raw, err := json.Marshal(ev)
	if err != nil {
		return StreamEvent{}, err
	}

	key := streamKey(incidentID)
	id, err := r.rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: key,
		MaxLen: streamMaxLen,
		Approx: true,
		Values: map[string]any{"data": string(raw)},
	}).Result()
	if err != nil {
		return StreamEvent{}, err
	}
	_ = r.rdb.Expire(ctx, key, streamTTL).Err()

	ev.ID = id
	return ev, nil
}

func (r *RedisBus) Subscribe(ctx context.Context, incidentID, lastEventID string) (<-chan StreamEvent, error) {
	cursor := lastEventID
	if cursor == "" {
		cursor = "0-0"
	}
	key := streamKey(incidentID)
	out := make(chan StreamEvent, 64)

	go func() {
		defer close(out)
		for {
			if ctx.Err() != nil {
				return
			}
			res, err := r.rdb.XRead(ctx, &redis.XReadArgs{
				Streams: []string{key, cursor},
				Count:   50,
				Block:   xreadBlockTimeout,
			}).Result()
			if err != nil {
				if errors.Is(err, redis.Nil) {
					continue
				}
				return
			}
			for _, st := range res {
				for _, msg := range st.Messages {
					cursor = msg.ID
					raw, _ := msg.Values["data"].(string)
					var ev StreamEvent
					if err := json.Unmarshal([]byte(raw), &ev); err != nil {
						continue
					}
					ev.ID = msg.ID
					select {
					case out <- ev:
					case <-ctx.Done():
						return
					}
					if ev.Terminal {
						return
					}
				}
			}
		}
	}()

	return out, nil
}

func (r *RedisBus) PublishDecision(ctx context.Context, d ApprovalDecision) error {
	raw, err := json.Marshal(d)
	if err != nil {
		return err
	}
	// Persist decision briefly so late subscribers never miss an early publish.
	if err := r.rdb.Set(ctx, approvalResKey(d.ApprovalID), raw, decisionKeyTTL).Err(); err != nil {
		return err
	}
	return r.rdb.Publish(ctx, approvalChannel(d.ApprovalID), raw).Err()
}

func (r *RedisBus) WaitDecision(ctx context.Context, approvalID string) (ApprovalDecision, error) {
	pubsub := r.rdb.Subscribe(ctx, approvalChannel(approvalID))
	defer pubsub.Close()

	// Check if decision was already persisted before subscription completed.
	if raw, err := r.rdb.Get(ctx, approvalResKey(approvalID)).Bytes(); err == nil {
		var d ApprovalDecision
		if json.Unmarshal(raw, &d) == nil {
			return d, nil
		}
	}

	ch := pubsub.Channel()
	for {
		select {
		case msg, ok := <-ch:
			if !ok {
				return ApprovalDecision{}, errors.New("approval pubsub closed")
			}
			var d ApprovalDecision
			if err := json.Unmarshal([]byte(msg.Payload), &d); err == nil {
				return d, nil
			}
		case <-ctx.Done():
			return ApprovalDecision{}, ctx.Err()
		}
	}
}

func (r *RedisBus) Close() error {
	return r.rdb.Close()
}
