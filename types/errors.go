package types

type ErrorWrap int

const (
	// ErrStorageUnavailable is returned instead of an accept when the share
	// could not be admitted to the accounting queue: the miner must not be
	// told "accepted" for work the pool cannot credit.
	ErrStorageUnavailable ErrorWrap = 20

	ErrJobNotFound    ErrorWrap = 21
	ErrDuplicateShare ErrorWrap = 22
	ErrLowDiffShare   ErrorWrap = 23

	ErrIncorrectExtraNonce2Size ErrorWrap = 24
	ErrIncorrectNonceSize       ErrorWrap = 25
	ErrNTimeOutOfRange          ErrorWrap = 26
	ErrIncorrectNTimeSize       ErrorWrap = 27
	ErrSubmitRejected           ErrorWrap = 28
)

var codeToErrMap = map[int]string{
	10: "you are banned by pool",
	20: "pool accounting unavailable, share not credited",
	21: "job not found",
	22: "duplicate share",
	23: "low difficulty share",
	24: "incorrect extranonce",
	25: "incorrect size of nonce",
	26: "incorrect size of ntime",
	27: "ntime out of range",
	28: "submit rejected",
}

func (err ErrorWrap) String() string {
	return codeToErrMap[int(err)]
}
