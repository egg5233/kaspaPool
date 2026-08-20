package types

import (
	"net"
)

type Share struct {
	JobId       int       `json:"jobId"`
	RemoteAddr  net.Addr  `json:"remoteAddr"`
	Miner       string    `json:"miner"`
	Rig         string    `json:"rig"`
	ErrorCode   ErrorWrap `json:"errorCode"`
	BlockHeight int64     `json:"height"`
	BlockReward uint64    `json:"blockReward"`
	Diff        float64   `json:"shareDiff"`
	HashDiff    float64   `json:"hashDiff"`
	BlockHash   string    `json:"blockHash"`
	BlockHex    string    `json:"blockHex"`
	TxHash      string    `json:"txHash"`
	Port        int       `json:"port"`
	Solo        bool      `json:"solo"`
	Tip         float64   `json:"tip"`
	IsAsic      bool      `json:"isAsic"`

	// ReceivedMilli is stamped once when the share is admitted to the
	// storage queue. Redis writes derive their member strings from it, so a
	// retried write is byte-identical to the first attempt (idempotent)
	// instead of double-counting under partial failures.
	ReceivedMilli int64 `json:"receivedMilli"`
}
