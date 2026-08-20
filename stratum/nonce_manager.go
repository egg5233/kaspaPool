package stratum

import (
	"slices"
	"sync"
)

// NonceManager hands out the pool's pre-generated extranonce1 values. Each
// connected client leases one and returns it on disconnect.
type NonceManager struct {
	nonces    []string
	nonceLock sync.RWMutex
}

func newNonceManager(nonces []string) *NonceManager {
	return &NonceManager{nonces: nonces}
}

// popNonce leases a nonce from the pool. ok is false when the pool is
// exhausted, in which case the caller must reject the connection.
func (nm *NonceManager) popNonce() (nonce string, ok bool) {
	nm.nonceLock.Lock()
	defer nm.nonceLock.Unlock()
	if len(nm.nonces) == 0 {
		return "", false
	}
	nonce, nm.nonces = nm.nonces[0], nm.nonces[1:]
	return nonce, true
}

// pushNonceFirst returns a nonce to the front of the pool so it is reused
// quickly, keeping the set of nonces in flight small.
func (nm *NonceManager) pushNonceFirst(input string) {
	if input == "" {
		return
	}
	nm.nonceLock.Lock()
	defer nm.nonceLock.Unlock()
	if !slices.Contains(nm.nonces, input) {
		nm.nonces = append([]string{input}, nm.nonces...)
	}
}

func (nm *NonceManager) available() int {
	nm.nonceLock.RLock()
	defer nm.nonceLock.RUnlock()
	return len(nm.nonces)
}
