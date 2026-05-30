# stream

A generic, buffered fan-in channel for Go: many producers `Send`, one consumer
ranges over `Chan()`. The shared mechanism behind grigsby event/audit streams
(jess, pinion), so the concurrency-safe close and backpressure semantics live
in one place instead of being copied per repo.

```go
s := stream.New[Event](16)

go func() {
	defer s.Close()
	for ev := range produce() {
		s.Send(ev) // blocks when the buffer is full (backpressure)
	}
}()

for ev := range s.Chan() {
	handle(ev)
}
```

## Guarantees

- **Backpressure.** `Send` blocks on a full buffer, bounding memory; a slow
  consumer slows producers.
- **Safe after close.** `Send` after `Close` is a no-op, never a panic.
- **Idempotent close.** `Close` can be called any number of times.
- **No deadlock on close.** `Close` unblocks any producer currently blocked on a
  full buffer, then closes the channel so a ranging consumer terminates.
- **Concurrent producers.** `Send` is safe to call from many goroutines.

Pure Go, no dependencies. `go get github.com/guygrigsby/stream`.
