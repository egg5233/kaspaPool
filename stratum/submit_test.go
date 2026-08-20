package stratum

import (
	"math/big"
	"testing"
)

func TestIsBlockCandidate(t *testing.T) {
	target := big.NewInt(1000)
	over := big.NewInt(2000) // hash above target: not a solve
	under := big.NewInt(500) // hash at/below target: a solve

	cases := []struct {
		name      string
		hash      *big.Int
		shareDiff float64
		netDiff   float64
		want      bool
	}{
		{"target met is authoritative", under, 1, 0, true},
		{"target met with netDiff known", under, 1, 100, true},
		{"ordinary share, netDiff known", over, 50, 100, false},
		{"share above netDiff", over, 200, 100, true},
		// The regression this guards: before the first stats poll NetDiff()
		// is 0 and every share compared > 0, sending all of them into the
		// found-block path to be rejected upstream.
		{"netDiff unknown must not classify by diff", over, 50, 0, false},
		{"netDiff unknown, high-diff share still not a block", over, 1e12, 0, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isBlockCandidate(target, tc.hash, tc.shareDiff, tc.netDiff); got != tc.want {
				t.Errorf("isBlockCandidate(hash=%v, shareDiff=%v, netDiff=%v) = %v, want %v", tc.hash, tc.shareDiff, tc.netDiff, got, tc.want)
			}
		})
	}
}

func TestSplitWorkerName(t *testing.T) {
	cases := []struct {
		name      string
		in        string
		wantMiner string
		wantRig   string
	}{
		{"wallet only", "kaspa:qq0m0kwl", "kaspa:qq0m0kwl", "unknown"},
		{"wallet and rig", "kaspa:qq0m0kwl.rig1", "kaspa:qq0m0kwl", "rig1"},
		{"legacy suffix stripped", "kaspa:qq0m0kwl.rig1#extra", "kaspa:qq0m0kwl", "rig1"},
		{"extra dot ignored", "kaspa:qq0m0kwl.rig1.sub", "kaspa:qq0m0kwl", "rig1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			miner, rig := splitWorkerName(tc.in)
			if miner != tc.wantMiner || rig != tc.wantRig {
				t.Errorf("splitWorkerName(%q) = (%q, %q), want (%q, %q)", tc.in, miner, rig, tc.wantMiner, tc.wantRig)
			}
		})
	}
}

func TestParseJobId(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want int
	}{
		{"hex", "0000000a", 10},
		{"hex letters", "ff", 255},
		{"decimal-looking hex", "12", 18},
		{"invalid", "zz", 0},
		{"empty", "", 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := parseJobId(tc.in); got != tc.want {
				t.Errorf("parseJobId(%q) = %d, want %d", tc.in, got, tc.want)
			}
		})
	}
}

func TestTrimQuotes(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{`"quoted"`, "quoted"},
		{"bare", "bare"},
		{`"`, `"`},
		{"", ""},
		{`"unbalanced`, `"unbalanced`},
	}
	for _, tc := range cases {
		if got := trimQuotes(tc.in); got != tc.want {
			t.Errorf("trimQuotes(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestAddBits(t *testing.T) {
	cases := []struct {
		name string
		hex  string
		bits int
		want string
	}{
		{"simple add", "00", 1, "01"},
		{"keeps width", "0f00", 2, "0f02"},
		{"carries", "0fff", 1, "1000"},
		{"invalid hex", "zz", 1, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := addBits(tc.hex, tc.bits); got != tc.want {
				t.Errorf("addBits(%q, %d) = %q, want %q", tc.hex, tc.bits, got, tc.want)
			}
		})
	}
}
