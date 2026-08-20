package stratum

import (
	"encoding/json"
	"strings"

	"github.com/egg5233/kaspool/daemons"
	"github.com/egg5233/kaspool/utils"
)

// setInitialDifficulty picks the starting difficulty for a fresh
// connection: sensible fixed values for known ASIC families, otherwise the
// port's configured difficulty.
func (sc *Client) setInitialDifficulty() {
	diff := 1.0
	if portOptions := sc.Options.Ports[sc.ConnectTo]; portOptions != nil {
		diff = portOptions.Diff
	}
	if sc.IsGoldShell {
		diff = 2048
	} else if strings.Contains(sc.Software(), "IceRiverMiner") &&
		(sc.ConnectTo == 10007 || sc.ConnectTo == 10017) {
		diff = 32768
	}
	sc.CurrentDifficulty.SetDiffValue(diff)
	sc.PreviousDifficulty.SetDiffValue(diff)
	sc.SendDifficulty(diff, true)
}

// EnqueueNextDifficulty stages a difficulty change; it is sent to the miner
// together with the response to its next share.
func (sc *Client) EnqueueNextDifficulty(nextDiff float64) bool {
	sc.PendingDifficulty = nextDiff
	return true
}

// SendDifficulty pushes a mining.set_difficulty notification unless the
// value is unchanged (forceSend overrides).
func (sc *Client) SendDifficulty(diff float64, forceSend bool) bool {
	if !forceSend && (diff == sc.CurrentDifficulty.DiffValue || diff == 0.0) {
		return false
	}

	sc.PreviousDifficulty.SetDiffValue(sc.CurrentDifficulty.DiffValue)
	sc.CurrentDifficulty.SetDiffValue(diff)

	request := &daemons.JsonRpcRequest{
		Id:     nil,
		Method: "mining.set_difficulty",
		Params: []json.RawMessage{utils.Jsonify(diff)},
	}
	if !sc.IsWindminer && !sc.IsIbelink {
		request.Version = "2.0"
	}
	sc.send(request)
	return true
}
