package config

type PortOptions struct {
	Diff    float64           `json:"diff"`
	VarDiff *VarDiffOptions   `json:"varDiff"`
	TLS     *TLSServerOptions `json:"tls"`
	SOLO    bool              `json:"solo"`
	IsAsic  bool              `json:"isAsic"`

	// ProxyProtocol enables parsing of HAProxy PROXY protocol v1 headers on
	// this port. Only enable it on ports reachable exclusively through a
	// trusted load balancer: any client on an exposed port could otherwise
	// spoof its source address.
	ProxyProtocol bool `json:"proxyProtocol"`
}
