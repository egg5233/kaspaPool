package config

import (
	"strings"
	"testing"
)

func validOptions() *Options {
	return &Options{
		ServerID:             "pool-1",
		Coin:                 &CoinOptions{Name: "kaspa"},
		BlockRefreshInterval: 500,
		TemplateAddresses:    []string{"kaspa:addr1"},
		Nonces:               []string{"a1b2c3"},
		API:                  &APIOptions{Host: "127.0.0.1", Port: 8117},
		Ports: map[int]*PortOptions{
			3032: {
				Diff: 8,
				VarDiff: &VarDiffOptions{
					MinDiff:       8,
					MaxDiff:       512,
					TargetTime:    15,
					RetargetTime:  90,
					MaxTargetTime: 18,
					MinTargetTime: 12,
				},
			},
		},
		Daemons: []*DaemonOptions{{Host: "127.0.0.1", Port: 16110}},
		Storage: &RedisOptions{Host: "127.0.0.1", Port: 6379},
	}
}

func TestValidateAcceptsValidConfig(t *testing.T) {
	if err := validOptions().Validate(); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
}

func TestValidateRejectsBrokenConfigs(t *testing.T) {
	cases := []struct {
		name    string
		mutate  func(*Options)
		wantErr string
	}{
		{"missing coin", func(o *Options) { o.Coin = nil }, "coin"},
		{"missing serverID", func(o *Options) { o.ServerID = "" }, "serverID"},
		{"no template address", func(o *Options) { o.TemplateAddresses = nil }, "templateAddresses"},
		{"no daemons", func(o *Options) { o.Daemons = nil }, "daemons"},
		{"daemon port out of range", func(o *Options) { o.Daemons[0].Port = 70000 }, "daemons"},
		{"no storage", func(o *Options) { o.Storage = nil }, "storage"},
		{"storage port out of range", func(o *Options) { o.Storage.Port = -1 }, "storage"},
		{"no api", func(o *Options) { o.API = nil }, "api"},
		{"api host empty", func(o *Options) { o.API.Host = "" }, "api"},
		{"api port out of range", func(o *Options) { o.API.Port = 65536 }, "api"},
		{"no nonces", func(o *Options) { o.Nonces = nil }, "nonces"},
		{"empty nonce", func(o *Options) { o.Nonces = []string{""} }, "nonces"},
		{"nonce not hex", func(o *Options) { o.Nonces = []string{"zzzzzz"} }, "hexadecimal"},
		{"nonce width mismatch", func(o *Options) { o.Nonces = []string{"a1b2c3", "ff"} }, "width"},
		{"duplicate nonce", func(o *Options) { o.Nonces = []string{"a1b2c3", "a1b2c3"} }, "more than once"},
		{"sibling extranonce overlap", func(o *Options) { o.Nonces = []string{"a1b2c3", "a1b2c5"} }, "overlap"},
		{"nonce overflows width", func(o *Options) { o.Nonces = []string{"fffffe"} }, "overflow"},
		{"no ports", func(o *Options) { o.Ports = nil }, "ports"},
		{"nil port options", func(o *Options) { o.Ports[3032] = nil }, "ports"},
		{"zero diff", func(o *Options) { o.Ports[3032].Diff = 0 }, "diff"},
		{"bad refresh interval", func(o *Options) { o.BlockRefreshInterval = 0 }, "blockRefreshInterval"},
		{"vardiff zero target time", func(o *Options) { o.Ports[3032].VarDiff.TargetTime = 0 }, "varDiff"},
		{"vardiff inverted diff range", func(o *Options) { o.Ports[3032].VarDiff.MaxDiff = 1 }, "varDiff"},
		{"tls without key", func(o *Options) { o.Ports[3032].TLS = &TLSServerOptions{CertFile: "only-cert.pem"} }, "TLS"},
		{"banning zero threshold", func(o *Options) {
			o.Banning = &BanningOptions{Time: 600, PurgeInterval: 300, CheckThreshold: 0, InvalidPercent: 50}
		}, "banning"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			o := validOptions()
			tc.mutate(o)
			err := o.Validate()
			if err == nil {
				t.Fatal("expected validation error, got nil")
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error %q does not mention %q", err, tc.wantErr)
			}
		})
	}
}

func TestServerTLSConfigRequiresCertAndKey(t *testing.T) {
	opts := &TLSServerOptions{}
	if _, err := opts.ToTLSConfig(); err == nil {
		t.Fatal("expected error for server TLS without cert/key")
	}
}

func TestNoncesSpacedExactlyFourApart(t *testing.T) {
	o := validOptions()
	o.Nonces = []string{"a1b2c3", "a1b2c7", "a1b2cb"}
	if err := o.Validate(); err != nil {
		t.Fatalf("nonces 4 apart must be accepted: %v", err)
	}
}

func TestLoadRejectsUnknownFields(t *testing.T) {
	if _, err := Load(strings.NewReader(`{"serverId_typo": "x"}`)); err == nil {
		t.Fatal("unknown JSON field accepted")
	}
}

func TestLoadValidConfig(t *testing.T) {
	input := `{
		"serverID": "pool-1",
		"coin": {"name": "kaspa"},
		"blockRefreshInterval": 500,
		"templateAddresses": ["kaspa:addr1"],
		"nonces": ["a1b2c3"],
		"api": {"host": "127.0.0.1", "port": 8117},
		"ports": {"3032": {"diff": 8}},
		"daemons": [{"host": "127.0.0.1", "port": 16110}],
		"storage": {"host": "127.0.0.1", "port": 6379}
	}`
	conf, err := Load(strings.NewReader(input))
	if err != nil {
		t.Fatal(err)
	}
	if conf.ServerID != "pool-1" || conf.Ports[3032] == nil {
		t.Fatalf("config not decoded as expected: %+v", conf)
	}
}
