package daemons

import (
	"sync"
	"testing"
)

// A daemon that is down at construction must still return a usable manager:
// handlers can be registered without panicking (previously a nil-client
// deref), RPC wrappers report a clean error, and the sync loop tolerates
// the missing client. This is the lifecycle gap where a daemon unavailable
// at startup used to be appended without any handlers installed.
func TestDownDaemonManagerStaysUsable(t *testing.T) {
	// 203.0.113.0/24 is TEST-NET-3: connect attempts fail without a listener.
	ks, err := NewKaspaAPI("203.0.113.1:1", "1000", 0)
	if err == nil {
		t.Skip("unexpectedly connected")
	}
	if ks == nil {
		t.Fatal("manager must be returned even when the daemon is down")
	}

	// These used to panic on ks.Kaspad == nil.
	ks.SetDisconnectHandler(func() {})
	ks.SetErrorHandler(func(error) {})
	ks.SetReconnectedHandler(func() {})

	if _, err := ks.GetBlockTemplate("addr", "info"); err == nil {
		t.Fatal("expected errNotConnected")
	}
	if _, err := ks.GetBlockDAGInfo(); err == nil {
		t.Fatal("expected errNotConnected")
	}
	if _, err := ks.SubmitBlock(nil); err == nil {
		t.Fatal("expected errNotConnected")
	}
	if ks.Client() != nil {
		t.Fatal("client must be nil while disconnected")
	}
	if ks.IsConnected.Load() {
		t.Fatal("must not report connected")
	}
}

// The client pointer and the handler registry are written by reconnect
// paths while other goroutines read them; this test drives both sides so
// `go test -race` can catch unsynchronized access (the original code kept
// a bare *RPCClient field).
func TestClientAndHandlerAccessIsRaceFree(t *testing.T) {
	ks := &KaspaApi{address: "203.0.113.1:1", blockWaitTime: "1000", Index: 0}

	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 4; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < 200; j++ {
				ks.Client()
				ks.GetBlockDAGInfo()
			}
		}()
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < 200; j++ {
				ks.SetDisconnectHandler(func() {})
				ks.SetErrorHandler(func(error) {})
				ks.SetReconnectedHandler(func() {})
				ks.setClient(nil)
				ks.onReconnected()
			}
		}()
	}
	close(start)
	wg.Wait()
}
