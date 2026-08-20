package utils

import (
	"encoding/json"
	"testing"
)

func TestJsonify(t *testing.T) {
	cases := []struct {
		name string
		in   interface{}
		want string
	}{
		{"string", "hello", `"hello"`},
		{"number", 42, "42"},
		{"slice", []int{1, 2}, "[1,2]"},
		{"nil", nil, "null"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := string(Jsonify(tc.in)); got != tc.want {
				t.Errorf("Jsonify(%v) = %s, want %s", tc.in, got, tc.want)
			}
		})
	}
}

func TestRawJsonToString(t *testing.T) {
	cases := []struct {
		name string
		in   json.RawMessage
		want string
	}{
		{"quoted", json.RawMessage(`"worker.rig"`), "worker.rig"},
		{"empty", json.RawMessage(`""`), ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := RawJsonToString(tc.in); got != tc.want {
				t.Errorf("RawJsonToString(%s) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestDecodeAddress(t *testing.T) {
	cases := []struct {
		name string
		addr string
		coin string
		want bool
	}{
		{"wrong prefix", "kaspa:qypqe2m055g5wtnyx7pgtsl3zkm2yl9r6l5vqhtsnn5w3vdgs6zc2ndc9k9zqx", "bitcoin", false},
		{"garbage", "not-an-address", "kaspa", false},
		{"empty", "", "kaspa", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := DecodeAddress(tc.addr, tc.coin); got != tc.want {
				t.Errorf("DecodeAddress(%q, %q) = %t, want %t", tc.addr, tc.coin, got, tc.want)
			}
		})
	}
}
