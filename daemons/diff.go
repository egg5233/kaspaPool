package daemons

import (
	"math/big"
)

// static value definitions to avoid overhead in diff translations
var (
	maxTarget = big.NewFloat(0xFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF)
	minHash   = new(big.Float).Quo(new(big.Float).SetMantExp(big.NewFloat(1), 256), maxTarget)
	bigGig    = big.NewFloat(1e9)
)

// Basically three different ways of representing difficulty, each used on
// different occasions.  All 3 are updated when the stratum diff is set via
// the setDiffValue method
type KaspaDiff struct {
	HashValue   float64  // previously known as shareValue
	DiffValue   float64  // previously known as fixedDifficulty
	TargetValue *big.Int // previously know as fixedDifficultyBI
}

func NewKaspaDiff() *KaspaDiff {
	return &KaspaDiff{}
}

func (k *KaspaDiff) SetDiffValue(diff float64) {
	k.DiffValue = diff
	k.TargetValue = DiffToTarget(diff)
	k.HashValue = DiffToHash(diff)
}

func DiffToTarget(diff float64) *big.Int {
	target := new(big.Float).Quo(maxTarget, big.NewFloat(diff))

	t, _ := target.Int(nil)
	return t
}

func DiffToHash(diff float64) float64 {
	hashVal := new(big.Float).Mul(minHash, big.NewFloat(diff))
	hashVal.Quo(hashVal, bigGig)

	h, _ := hashVal.Float64()
	return h
}

var bi = big.NewInt(16777215)

func CalculateTarget(bits uint64) big.Int {
	truncated := uint64(bits) >> 24
	mantissa := bits & bi.Uint64()
	exponent := uint64(0)
	if truncated <= 3 {
		mantissa = mantissa >> (8 * (3 - truncated))
	} else {
		exponent = 8 * ((bits >> 24) - 3)
	}

	// actual final diff (mant << exp)
	diff := big.Int{}
	diff.SetUint64(mantissa)
	diff.Lsh(&diff, uint(exponent))

	return diff
}
