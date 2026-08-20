package config

type BanningOptions struct {
	Time             int     `json:"time"`
	InvalidPercent   float64 `json:"invalidPercent"`
	CheckThreshold   uint64  `json:"checkThreshold"`
	PurgeInterval    int     `json:"purgeInterval"`    // unit seconds
	SusCountForMiner int     `json:"susCountForMiner"` // number of SUS act to trigger ban
	SusCountForOther int     `json:"susCountForOther"` // number of SUS act to trigger ban
	PermaBanCount    int     `json:"permaBanCount"`    // number of banned times to block IP from reconnectting
}
