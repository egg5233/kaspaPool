package config

type Options struct {
	ServerID string       `json:"serverID"`
	Coin     *CoinOptions `json:"coin"`

	BlockRefreshInterval int      `json:"blockRefreshInterval"`
	TemplateAddresses    []string `json:"templateAddresses"`

	API     *APIOptions          `json:"api"`
	Banning *BanningOptions      `json:"banning"`
	Ports   map[int]*PortOptions `json:"ports"`
	Daemons []*DaemonOptions     `json:"daemons"`
	Storage *RedisOptions        `json:"storage"`
	Nonces  []string             `json:"nonces"`
}
