package vardiff

import (
	"math"
	"strings"
	"time"

	"github.com/egg5233/kaspool/config"
)

type VarDiff struct {
	Options       *config.VarDiffOptions
	BufferSize    int64
	MaxTargetTime float64
	MinTargetTime float64

	TimeBuffer    *RingBuffer
	LastRtc       int64
	LastTimestamp int64

	RetargetTime int64
	TargetTime   int64
	MinDiff      float64
	MaxDiff      float64
	X2Mode       bool
}

// NewVarDiff returns nil when variable difficulty is not configured (or is
// configured with unusable timings); callers treat a nil *VarDiff as
// "fixed difficulty".
func NewVarDiff(options *config.VarDiffOptions) *VarDiff {
	if options == nil || options.TargetTime <= 0 || options.RetargetTime <= 0 {
		return nil
	}
	timestamp := time.Now().Unix()
	bufferSize := options.RetargetTime / options.TargetTime * 4
	return &VarDiff{
		Options:       options,
		BufferSize:    bufferSize,
		MaxTargetTime: options.MaxTargetTime,
		MinTargetTime: options.MinTargetTime,
		TimeBuffer:    NewRingBuffer(bufferSize),
		LastRtc:       timestamp - options.RetargetTime/2,
		LastTimestamp: timestamp,
		RetargetTime:  options.RetargetTime,
		TargetTime:    options.TargetTime,
		MinDiff:       options.MinDiff,
		MaxDiff:       options.MaxDiff,
		X2Mode:        options.X2Mode,
	}
}

// CalcNextDiff returns the difficulty a GPU miner should move to, or 0
// while the retarget window is still collecting share times.
func (vd *VarDiff) CalcNextDiff(currentDiff float64) float64 {
	if currentDiff >= 8192.0 {
		return currentDiff
	}
	newDiff, _ := vd.retarget(currentDiff)
	return newDiff
}

// CalcNextDiff_asic is the ASIC flavor: some firmware only performs well at
// a fixed difficulty, so those get pinned; the rest retarget like GPUs but
// snap to a power of two.
func (vd *VarDiff) CalcNextDiff_asic(currentDiff float64, software string) float64 {
	if strings.Contains(software, "BzMiner-v9.0.0") { //wind
		return 16384
	}
	if strings.Contains(software, "IceRiverMiner-v1.1") && currentDiff >= 8192.0 {
		return currentDiff
	}
	if strings.Contains(software, "GodMiner") && currentDiff < 8192.0 {
		return 8192
	}
	if strings.Contains(software, "cgminer/6.0.17") { //ibelink
		return 16384
	}

	newDiff, adjusted := vd.retarget(currentDiff)
	if adjusted {
		newDiff = float64(roundToPowerOfTwo(newDiff))
	}
	return newDiff
}

// retarget drives both variants: it accumulates the time between shares
// and, once per RetargetTime window, scales the difficulty so the average
// share time approaches TargetTime. It returns 0 while still sampling and
// currentDiff when the average is inside the accepted band; adjusted is
// true only when a rescaled difficulty is returned.
func (vd *VarDiff) retarget(currentDiff float64) (newDiff float64, adjusted bool) {
	timestamp := time.Now().Unix()

	if vd.LastRtc == 0 {
		vd.LastRtc = timestamp - vd.RetargetTime/2
		vd.LastTimestamp = timestamp
		return 0, false
	}

	vd.TimeBuffer.Append(timestamp - vd.LastTimestamp)
	vd.LastTimestamp = timestamp

	if (timestamp-vd.LastRtc) < vd.RetargetTime && vd.TimeBuffer.Size() > 0 {
		return 0, false
	}

	vd.LastRtc = timestamp
	avg := vd.TimeBuffer.Avg()
	ddiff := float64(vd.TargetTime) / avg

	if avg > vd.MaxTargetTime && currentDiff > vd.MinDiff {
		// Shares come in too slowly: lower the difficulty (halve in X2Mode),
		// clamped at MinDiff.
		if vd.X2Mode {
			ddiff = 0.5
		}
		if ddiff*currentDiff < vd.MinDiff {
			ddiff = vd.MinDiff / currentDiff
		}
	} else if avg < vd.MinTargetTime {
		// Shares come in too quickly: raise the difficulty (double in
		// X2Mode), clamped at MaxDiff.
		if vd.X2Mode {
			ddiff = 2
		}
		if ddiff*currentDiff > vd.MaxDiff {
			ddiff = vd.MaxDiff / currentDiff
		}
	} else {
		return currentDiff, false
	}

	newDiff = currentDiff * ddiff
	if newDiff <= 0 {
		newDiff = currentDiff
	}

	vd.TimeBuffer.Clear()
	return newDiff, true
}

func roundToPowerOfTwo(num float64) int {
	if num <= 0 {
		return 0
	}

	exp := math.Ceil(math.Log2(num))
	powerOfTwo := math.Pow(2, exp)
	return int(powerOfTwo)
}
