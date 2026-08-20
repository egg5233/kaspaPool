package stratum

import "testing"

func TestPopNonceEmptyPool(t *testing.T) {
	nm := newNonceManager(nil)
	if nonce, ok := nm.popNonce(); ok || nonce != "" {
		t.Fatalf("popNonce on empty pool = (%q, %t), want (\"\", false)", nonce, ok)
	}
}

func TestPopNonceExhaustion(t *testing.T) {
	nm := newNonceManager([]string{"aa", "bb"})
	for _, want := range []string{"aa", "bb"} {
		nonce, ok := nm.popNonce()
		if !ok || nonce != want {
			t.Fatalf("popNonce = (%q, %t), want (%q, true)", nonce, ok, want)
		}
	}
	if _, ok := nm.popNonce(); ok {
		t.Fatal("popNonce should fail once the pool is exhausted")
	}

	nm.pushNonceFirst("aa")
	nonce, ok := nm.popNonce()
	if !ok || nonce != "aa" {
		t.Fatalf("popNonce after push = (%q, %t), want (\"aa\", true)", nonce, ok)
	}
}

func TestPushNonceFirstIgnoresEmptyAndDuplicates(t *testing.T) {
	nm := newNonceManager([]string{"aa"})
	nm.pushNonceFirst("")
	nm.pushNonceFirst("aa")
	if got := nm.available(); got != 1 {
		t.Fatalf("available = %d, want 1", got)
	}
}
