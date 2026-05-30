// Package stream is a generic, buffered fan-in channel: many producers Send,
// one consumer ranges over Chan(). It is the shared mechanism behind grigsby
// event/audit streams (jess, pinion), so the concurrency-safe close and
// backpressure semantics live in one place rather than being copied per repo.
//
// Backpressure is by blocking send against the buffered channel: a slow
// consumer slows producers, bounding memory. Send after Close is a no-op
// (never a panic), so a producer that outlives the stream is harmless. Close is
// idempotent and unblocks any producer currently blocked on a full buffer, so a
// graceful Close never hangs behind a slow or absent consumer.
package stream

import "sync"

// Stream multiplexes values of type T from many producers onto a single
// consumer that ranges over Chan() (fan-in). The zero value is not usable;
// construct with New.
type Stream[T any] struct {
	mu     sync.RWMutex
	ch     chan T
	closed bool
	// done is closed by Close before it takes the write lock, so a Send blocked
	// on a full buffer (holding the read lock) unblocks immediately instead of
	// stalling Close.
	done      chan struct{}
	closeOnce sync.Once
}

// New returns a Stream whose channel buffers up to buffer values.
func New[T any](buffer int) *Stream[T] {
	return &Stream[T]{ch: make(chan T, buffer), done: make(chan struct{})}
}

// Chan returns the receive channel. It is closed when Close runs, so callers
// can range over it.
func (s *Stream[T]) Chan() <-chan T { return s.ch }

// Send delivers v to the consumer. It blocks while the buffer is full, unless
// the stream is closed (then it drops v and returns).
//
// The read lock is held across the channel send so Close, which needs the write
// lock, cannot close the channel mid-send. The select also watches done so a
// Close concurrent with a blocked send unblocks it rather than deadlocking.
func (s *Stream[T]) Send(v T) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return
	}
	select {
	case s.ch <- v:
	case <-s.done:
	}
}

// Close closes the stream. Idempotent. Subsequent Send calls are no-ops and the
// channel is closed so consumers ranging over it terminate. Close signals done
// first (no lock) to release any blocked Send, then takes the write lock to
// close the channel safely.
func (s *Stream[T]) Close() {
	s.closeOnce.Do(func() {
		close(s.done)
		s.mu.Lock()
		s.closed = true
		close(s.ch)
		s.mu.Unlock()
	})
}
