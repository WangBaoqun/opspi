package eventbus

import (
	"context"
	"strconv"
	"sync"
)

type incidentStream struct {
	events   []StreamEvent
	closed   bool
	watchers map[chan StreamEvent]struct{}
}

// MemoryBus is an in-memory EventBus supporting Last-Event-ID replay, live fan-out,
// and race-free approval decision wakeups.
type MemoryBus struct {
	mu        sync.Mutex
	streams   map[string]*incidentStream
	decisions map[string]ApprovalDecision
	waiters   map[string][]chan ApprovalDecision
}

func NewMemoryBus() *MemoryBus {
	return &MemoryBus{
		streams:   make(map[string]*incidentStream),
		decisions: make(map[string]ApprovalDecision),
		waiters:   make(map[string][]chan ApprovalDecision),
	}
}

func (b *MemoryBus) getOrCreateStreamLocked(incidentID string) *incidentStream {
	st, ok := b.streams[incidentID]
	if !ok {
		st = &incidentStream{watchers: make(map[chan StreamEvent]struct{})}
		b.streams[incidentID] = st
	}
	return st
}

func (b *MemoryBus) Publish(_ context.Context, incidentID string, ev StreamEvent) (StreamEvent, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	st := b.getOrCreateStreamLocked(incidentID)
	ev.IncidentID = incidentID
	ev.ID = strconv.Itoa(len(st.events) + 1)
	st.events = append(st.events, ev)

	for ch := range st.watchers {
		select {
		case ch <- ev:
		default:
			// Slow consumer; avoid blocking publisher.
		}
		if ev.Terminal {
			close(ch)
			delete(st.watchers, ch)
		}
	}
	if ev.Terminal {
		st.closed = true
	}
	return ev, nil
}

func (b *MemoryBus) Subscribe(ctx context.Context, incidentID, lastEventID string) (<-chan StreamEvent, error) {
	afterSeq := 0
	if lastEventID != "" {
		if n, err := strconv.Atoi(lastEventID); err == nil && n > 0 {
			afterSeq = n
		}
	}

	out := make(chan StreamEvent, 64)

	b.mu.Lock()
	st := b.getOrCreateStreamLocked(incidentID)

	// Collect historical backlog strictly after lastEventID.
	var replay []StreamEvent
	if afterSeq < len(st.events) {
		replay = append(replay, st.events[afterSeq:]...)
	}
	alreadyClosed := st.closed
	var liveCh chan StreamEvent
	if !alreadyClosed {
		liveCh = make(chan StreamEvent, 64)
		st.watchers[liveCh] = struct{}{}
	}
	b.mu.Unlock()

	go func() {
		defer close(out)
		defer func() {
			if liveCh != nil {
				b.mu.Lock()
				delete(st.watchers, liveCh)
				b.mu.Unlock()
			}
		}()

		for _, ev := range replay {
			select {
			case out <- ev:
			case <-ctx.Done():
				return
			}
			if ev.Terminal {
				return
			}
		}
		if alreadyClosed {
			return
		}

		for {
			select {
			case ev, ok := <-liveCh:
				if !ok {
					return
				}
				select {
				case out <- ev:
				case <-ctx.Done():
					return
				}
				if ev.Terminal {
					return
				}
			case <-ctx.Done():
				return
			}
		}
	}()

	return out, nil
}

func (b *MemoryBus) PublishDecision(_ context.Context, d ApprovalDecision) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.decisions[d.ApprovalID] = d
	for _, ch := range b.waiters[d.ApprovalID] {
		select {
		case ch <- d:
		default:
		}
		close(ch)
	}
	delete(b.waiters, d.ApprovalID)
	return nil
}

func (b *MemoryBus) WaitDecision(ctx context.Context, approvalID string) (ApprovalDecision, error) {
	b.mu.Lock()
	if d, ok := b.decisions[approvalID]; ok {
		b.mu.Unlock()
		return d, nil
	}
	ch := make(chan ApprovalDecision, 1)
	b.waiters[approvalID] = append(b.waiters[approvalID], ch)
	b.mu.Unlock()

	select {
	case d := <-ch:
		return d, nil
	case <-ctx.Done():
		b.mu.Lock()
		list := b.waiters[approvalID]
		for i, c := range list {
			if c == ch {
				b.waiters[approvalID] = append(list[:i], list[i+1:]...)
				break
			}
		}
		b.mu.Unlock()
		return ApprovalDecision{}, ctx.Err()
	}
}

func (b *MemoryBus) Close() error { return nil }
