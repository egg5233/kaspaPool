package vardiff

import (
	"testing"
	"time"

	"github.com/egg5233/kaspool/config"
)

func testOptions() *config.VarDiffOptions {
	return &config.VarDiffOptions{
		MinDiff:       8,
		MaxDiff:       512,
		TargetTime:    15,
		RetargetTime:  90,
		MaxTargetTime: 18,
		MinTargetTime: 12,
	}
}

// due rewinds the retarget clock so the next Calc call actually retargets,
// and pre-fills the share-time buffer with a fixed per-share time.
func due(vd *VarDiff, perShare int64, shares int) {
	now := time.Now().Unix()
	vd.LastRtc = now - vd.RetargetTime - 1
	vd.LastTimestamp = now - perShare
	for i := 0; i < shares-1; i++ {
		vd.TimeBuffer.Append(perShare)
	}
}

func TestCalcNextDiffRaisesWhenSharesTooFast(t *testing.T) {
	vd := NewVarDiff(testOptions())
	due(vd, 5, 8) // 5s per share, target is 15s

	got := vd.CalcNextDiff(16)
	if got <= 16 {
		t.Errorf("CalcNextDiff = %v, want a raise above 16", got)
	}
	if got > vd.MaxDiff {
		t.Errorf("CalcNextDiff = %v, exceeds MaxDiff %v", got, vd.MaxDiff)
	}
}

func TestCalcNextDiffLowersWhenSharesTooSlow(t *testing.T) {
	vd := NewVarDiff(testOptions())
	due(vd, 60, 8) // 60s per share, target is 15s

	got := vd.CalcNextDiff(64)
	if got >= 64 || got == 0 {
		t.Errorf("CalcNextDiff = %v, want a reduction below 64", got)
	}
	if got < vd.MinDiff {
		t.Errorf("CalcNextDiff = %v, below MinDiff %v", got, vd.MinDiff)
	}
}

func TestCalcNextDiffKeepsDiffInsideTargetBand(t *testing.T) {
	vd := NewVarDiff(testOptions())
	due(vd, 15, 8) // exactly on target

	if got := vd.CalcNextDiff(64); got != 64 {
		t.Errorf("CalcNextDiff = %v, want unchanged 64", got)
	}
}

func TestCalcNextDiffWaitsForRetargetWindow(t *testing.T) {
	vd := NewVarDiff(testOptions())
	// Fresh vardiff: window not yet elapsed, so no adjustment is proposed.
	if got := vd.CalcNextDiff(64); got != 0 {
		t.Errorf("CalcNextDiff = %v, want 0 while sampling", got)
	}
}

func TestCalcNextDiffCapsHighDifficulty(t *testing.T) {
	vd := NewVarDiff(testOptions())
	if got := vd.CalcNextDiff(8192); got != 8192 {
		t.Errorf("CalcNextDiff = %v, want 8192 passthrough", got)
	}
}

func TestCalcNextDiffAsicPinsKnownFirmware(t *testing.T) {
	cases := []struct {
		name     string
		software string
		current  float64
		want     float64
	}{
		{"windminer pinned", "BzMiner-v9.0.0", 512, 16384},
		{"ibelink pinned", "cgminer/6.0.17", 512, 16384},
		{"godminer floor", "GodMiner-2.0", 512, 8192},
		{"iceriver v1.1 keeps high diff", "IceRiverMiner-v1.1", 16384, 16384},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			vd := NewVarDiff(testOptions())
			if got := vd.CalcNextDiff_asic(tc.current, tc.software); got != tc.want {
				t.Errorf("CalcNextDiff_asic(%v, %q) = %v, want %v", tc.current, tc.software, got, tc.want)
			}
		})
	}
}

func TestCalcNextDiffAsicSnapsToPowerOfTwo(t *testing.T) {
	vd := NewVarDiff(testOptions())
	due(vd, 5, 8)

	got := vd.CalcNextDiff_asic(48, "IceRiverMiner-v1.2")
	if got == 0 || got == 48 {
		t.Fatalf("CalcNextDiff_asic = %v, want an adjustment", got)
	}
	if r := float64(roundToPowerOfTwo(got)); r != got {
		t.Errorf("CalcNextDiff_asic = %v, not a power of two", got)
	}
}

func TestRoundToPowerOfTwo(t *testing.T) {
	cases := []struct {
		in   float64
		want int
	}{
		{0, 0},
		{-3, 0},
		{1, 1},
		{3, 4},
		{4, 4},
		{5, 8},
		{1000, 1024},
	}
	for _, tc := range cases {
		if got := roundToPowerOfTwo(tc.in); got != tc.want {
			t.Errorf("roundToPowerOfTwo(%v) = %d, want %d", tc.in, got, tc.want)
		}
	}
}
