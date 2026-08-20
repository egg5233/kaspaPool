package config

import (
	"crypto/tls"
	"fmt"
)

type TLSClientOptions struct {
	CertFile string `json:"certFile"`
	KeyFile  string `json:"keyFile"`

	// InsecureSkipVerify disables server certificate verification. Only for
	// test setups; never enable it against a Redis instance you do not own.
	InsecureSkipVerify bool `json:"insecureSkipVerify"`
}

func (to *TLSClientOptions) ToTLSConfig() (*tls.Config, error) {
	certs := make([]tls.Certificate, 0)
	if len(to.CertFile) > 0 && len(to.KeyFile) > 0 {
		cert, err := tls.LoadX509KeyPair(to.CertFile, to.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("loading client TLS key pair: %w", err)
		}
		certs = append(certs, cert)
	}

	return &tls.Config{
		Certificates:       certs,
		InsecureSkipVerify: to.InsecureSkipVerify,
	}, nil
}

type TLSServerOptions struct {
	CertFile string `json:"certFile"`
	KeyFile  string `json:"keyFile"`
	CAFile   string `json:"caFile"`
}

func (to *TLSServerOptions) ToTLSConfig() (*tls.Config, error) {
	if len(to.CertFile) == 0 || len(to.KeyFile) == 0 {
		return nil, fmt.Errorf("server TLS requires both certFile and keyFile")
	}
	cert, err := tls.LoadX509KeyPair(to.CertFile, to.KeyFile)
	if err != nil {
		return nil, fmt.Errorf("loading server TLS key pair: %w", err)
	}

	return &tls.Config{
		Certificates: []tls.Certificate{cert},
	}, nil
}
