package config

import (
	"fmt"
	"slices"
	"strconv"
)

// Validate checks the loaded configuration for missing or nonsensical
// values so that misconfiguration fails at startup with a clear message
// instead of surfacing as a panic deep inside a runtime path.
func (o *Options) Validate() error {
	if o.ServerID == "" {
		return fmt.Errorf("serverID is required")
	}
	if o.Coin == nil || o.Coin.Name == "" {
		return fmt.Errorf("coin.name is required")
	}
	if len(o.TemplateAddresses) == 0 {
		return fmt.Errorf("at least one templateAddresses entry is required")
	}
	if len(o.Daemons) == 0 {
		return fmt.Errorf("at least one daemons entry is required")
	}
	for i, d := range o.Daemons {
		if d == nil || d.Host == "" || !validPort(d.Port) {
			return fmt.Errorf("daemons[%d]: host and a port in 1-65535 are required", i)
		}
	}
	if o.Storage == nil {
		return fmt.Errorf("storage (redis) configuration is required")
	}
	if o.Storage.Network != "unix" {
		if o.Storage.Host == "" || !validPort(o.Storage.Port) {
			return fmt.Errorf("storage: host and a port in 1-65535 are required")
		}
	}
	if _, err := o.Storage.ToRedisOptions(); err != nil {
		return fmt.Errorf("storage: %w", err)
	}
	if o.API == nil || o.API.Host == "" || !validPort(o.API.Port) {
		return fmt.Errorf("api: host and a port in 1-65535 are required")
	}
	if o.BlockRefreshInterval <= 0 {
		return fmt.Errorf("blockRefreshInterval must be > 0 (milliseconds)")
	}
	if err := validateNonces(o.Nonces); err != nil {
		return err
	}
	if len(o.Ports) == 0 {
		return fmt.Errorf("at least one ports entry is required")
	}
	for port, po := range o.Ports {
		if port <= 0 || port > 65535 {
			return fmt.Errorf("ports: %d is not a valid TCP port", port)
		}
		if po == nil {
			return fmt.Errorf("ports.%d: options are required", port)
		}
		if po.Diff <= 0 {
			return fmt.Errorf("ports.%d: diff must be > 0", port)
		}
		if po.TLS != nil {
			if _, err := po.TLS.ToTLSConfig(); err != nil {
				return fmt.Errorf("ports.%d: %w", port, err)
			}
		}
		if err := validateVarDiff(port, po.VarDiff); err != nil {
			return err
		}
	}
	if err := validateBanning(o.Banning); err != nil {
		return err
	}
	return nil
}

func validPort(p int) bool {
	return p >= 1 && p <= 65535
}

// validateNonces checks the extranonce1 pool. Each connection leases one
// nonce, and some ASIC firmware additionally mines the derived sibling
// ranges nonce+1..nonce+3 (see stratum.grantExtraNonceRange), so nonces must
// be valid hex of one common width, unique, numerically at least 4 apart,
// and far enough from the top of their width that deriving +3 cannot
// overflow into a wider string.
func validateNonces(nonces []string) error {
	if len(nonces) == 0 {
		return fmt.Errorf("at least one nonces entry is required")
	}
	width := len(nonces[0])
	if width < 1 || width > 14 {
		return fmt.Errorf("nonces: width must be 1-14 hex digits, got %d", width)
	}

	values := make([]uint64, 0, len(nonces))
	for i, n := range nonces {
		if n == "" {
			return fmt.Errorf("nonces[%d] is empty", i)
		}
		if len(n) != width {
			return fmt.Errorf("nonces[%d]: %q has %d hex digits, but all nonces must share the width of the first (%d)", i, n, len(n), width)
		}
		v, err := strconv.ParseUint(n, 16, 64)
		if err != nil {
			return fmt.Errorf("nonces[%d]: %q is not valid hexadecimal", i, n)
		}
		values = append(values, v)
	}

	sorted := slices.Clone(values)
	slices.Sort(sorted)
	for i := 1; i < len(sorted); i++ {
		switch {
		case sorted[i] == sorted[i-1]:
			return fmt.Errorf("nonces: %0*x appears more than once", width, sorted[i])
		case sorted[i]-sorted[i-1] < 4:
			return fmt.Errorf("nonces: %0*x and %0*x are less than 4 apart, their derived sibling extranonce ranges (+1..+3) would overlap", width, sorted[i-1], width, sorted[i])
		}
	}
	maxForWidth := uint64(1)<<(4*width) - 1
	if sorted[len(sorted)-1] > maxForWidth-3 {
		return fmt.Errorf("nonces: %0*x is too close to the top of its %d-digit range, deriving +3 would overflow the width", width, sorted[len(sorted)-1], width)
	}
	return nil
}

func validateVarDiff(port int, vd *VarDiffOptions) error {
	if vd == nil {
		return nil
	}
	if vd.TargetTime <= 0 || vd.RetargetTime <= 0 {
		return fmt.Errorf("ports.%d.varDiff: targetTime and retargetTime must be > 0", port)
	}
	if vd.MinDiff <= 0 || vd.MaxDiff < vd.MinDiff {
		return fmt.Errorf("ports.%d.varDiff: need 0 < minDiff <= maxDiff", port)
	}
	if vd.MinTargetTime <= 0 || vd.MaxTargetTime < vd.MinTargetTime {
		return fmt.Errorf("ports.%d.varDiff: need 0 < minTargetTime <= maxTargetTime", port)
	}
	return nil
}

func validateBanning(b *BanningOptions) error {
	if b == nil {
		return nil // banning is optional
	}
	if b.Time <= 0 || b.PurgeInterval <= 0 {
		return fmt.Errorf("banning: time and purgeInterval must be > 0 (seconds)")
	}
	if b.CheckThreshold == 0 || b.InvalidPercent <= 0 || b.InvalidPercent > 100 {
		return fmt.Errorf("banning: need checkThreshold > 0 and invalidPercent in (0,100]")
	}
	return nil
}
