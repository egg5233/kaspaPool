package config

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
)

// Load decodes and validates a configuration. Unknown JSON fields are
// rejected so a typo'd option name fails at startup instead of silently
// running with the default.
func Load(r io.Reader) (*Options, error) {
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()
	var conf Options
	if err := dec.Decode(&conf); err != nil {
		return nil, err
	}
	if err := conf.Validate(); err != nil {
		return nil, err
	}
	return &conf, nil
}

// LoadFile loads and validates the configuration file at fileName.
func LoadFile(fileName string) (*Options, error) {
	f, err := os.Open(fileName)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	conf, err := Load(f)
	if err != nil {
		return nil, fmt.Errorf("invalid config %s: %w", fileName, err)
	}
	return conf, nil
}
