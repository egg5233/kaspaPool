package utils

import (
	"encoding/json"

	logging "github.com/ipfs/go-log/v2"
	"github.com/kaspanet/kaspad/util/bech32"
)

var log = logging.Logger("utils")

// Jsonify marshals a value, returning nil on failure. Used for stratum
// message parameters where a marshal error is a programming bug.
func Jsonify(i interface{}) []byte {
	r, err := json.Marshal(i)
	if err != nil {
		log.Error("Jsonify: ", err)
		return nil
	}
	return r
}

// RawJsonToString unquotes a JSON string value ("x" -> x).
func RawJsonToString(raw json.RawMessage) string {
	var str string
	if err := json.Unmarshal(raw, &str); err != nil {
		log.Error(err)
	}
	return str
}

// DecodeAddress reports whether addr is a valid bech32 address carrying the
// coin's prefix (e.g. "kaspa:...").
func DecodeAddress(addr string, coin string) bool {
	prefix, _, _, err := bech32.Decode(addr)
	if err != nil {
		return false
	}
	if prefix != coin {
		log.Info("not valid addr")
		return false
	}
	return true
}
