package config

import "strconv"

// DaemonOptions locates one kaspad node's gRPC interface.
type DaemonOptions struct {
	Host string `json:"host"`
	Port int    `json:"port"`
}

func (d *DaemonOptions) Addr() string {
	return d.Host + ":" + strconv.Itoa(d.Port)
}
