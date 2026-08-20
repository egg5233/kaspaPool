package config

type VarDiffOptions struct {
	MinDiff       float64 `json:"minDiff"`
	MaxDiff       float64 `json:"maxDiff"`
	TargetTime    int64   `json:"targetTime"`
	RetargetTime  int64   `json:"retargetTime"`
	X2Mode        bool    `json:"x2mode"`
	MaxTargetTime float64 `json:"maxTargetTime"`
	MinTargetTime float64 `json:"minTargetTime"`
}
