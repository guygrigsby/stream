package stream

import (
	"sync"
	"testing"
	"time"
)

func TestSendReceive(t *testing.T) {
	s := New[int](4)
	go func() {
		s.Send(1)
		s.Send(2)
		s.Send(3)
		s.Close()
	}()
	var got []int
	for v := range s.Chan() {
		got = append(got, v)
	}
	if len(got) != 3 || got[0] != 1 || got[2] != 3 {
		t.Fatalf("got %v, want [1 2 3]", got)
	}
}

func TestSendAfterCloseIsNoop(t *testing.T) {
	s := New[string](1)
	s.Close()
	s.Send("x") // must not panic
	s.Close()   // idempotent
	if _, ok := <-s.Chan(); ok {
		t.Fatal("channel should be closed and drained")
	}
}

func TestCloseUnblocksBlockedSend(t *testing.T) {
	s := New[int](0) // unbuffered: Send blocks until received or closed
	started := make(chan struct{})
	done := make(chan struct{})
	go func() {
		close(started)
		s.Send(1) // blocks: no consumer
		close(done)
	}()
	<-started
	time.Sleep(10 * time.Millisecond) // let the sender reach the blocked send
	s.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Close did not unblock a blocked Send")
	}
}

func TestConcurrentSenders(t *testing.T) {
	s := New[int](100)
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			for j := range 10 {
				s.Send(j)
			}
		})
	}
	go func() {
		wg.Wait()
		s.Close()
	}()
	count := 0
	for range s.Chan() {
		count++
	}
	if count != 100 {
		t.Fatalf("got %d values, want 100", count)
	}
}
