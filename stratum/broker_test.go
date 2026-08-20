package stratum

import (
	"testing"
	"time"
)

func TestBrokerPublishReachesSubscriber(t *testing.T) {
	b := NewBroker[int]()
	go b.Start()
	defer b.Stop()

	ch := b.Subscribe()

	// The subscription and the publish travel on separate channels, so a
	// single publish may be processed before the subscription registers;
	// keep publishing until the message arrives.
	deadline := time.After(2 * time.Second)
	for {
		b.Publish(42)
		select {
		case got := <-ch:
			if got != 42 {
				t.Fatalf("received %d, want 42", got)
			}
			return
		case <-deadline:
			t.Fatal("timed out waiting for published message")
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// A subscriber must be able to unsubscribe without closing its channel and
// without a subsequent publish panicking (send on closed channel).
func TestBrokerUnsubscribeThenPublish(t *testing.T) {
	b := NewBroker[int]()
	go b.Start()
	defer b.Stop()

	ch := b.Subscribe()
	b.Unsubscribe(ch)
	b.Publish(1)
	b.Publish(2) // processed only after the unsubscribe, so ch is gone
}

// Subscribe/Unsubscribe/Publish must not block forever on a stopped broker.
func TestBrokerOperationsAfterStop(t *testing.T) {
	b := NewBroker[int]()
	go b.Start()
	b.Stop()

	done := make(chan struct{})
	go func() {
		ch := b.Subscribe()
		b.Publish(1)
		b.Unsubscribe(ch)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("broker operations blocked after Stop")
	}
}
