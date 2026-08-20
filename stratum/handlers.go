package stratum

import (
	"encoding/json"
	"fmt"
	"math/big"
	"net"
	"strings"
	"time"

	"github.com/egg5233/kaspool/daemons"
	"github.com/egg5233/kaspool/utils"
)

// detectMinerQuirks classifies the mining software from its subscribe
// banner. Each family speaks a slightly different stratum dialect (job
// format, extranonce negotiation, response framing), so the flags set here
// steer the rest of the client's protocol handling.
func (sc *Client) detectMinerQuirks() {
	software := sc.Software()
	if strings.Contains(software, "Bz") {
		sc.UsingBigJob = true
	}
	if strings.Contains(software, "BzMiner-v9.0.0") {
		sc.IsWindminer = true
	}
	if strings.Contains(software, "BzMiner/v14.0.2") {
		sc.IsGoldShell = true
		sc.UsingBigJob = false
	}
	if strings.Contains(software, "IceRiverMiner") {
		sc.IsAsic = true
		sc.grantExtraNonceRange()
	}
	if strings.Contains(software, "IceRiverMiner-v1.2") {
		sc.FourExNonces = true
	}
	if strings.Contains(software, "GodMiner") {
		sc.IsAntMiner = true
		sc.FourExNonces = true
		sc.grantExtraNonceRange()
	}
	if strings.Contains(software, "cgminer/6.0.17") {
		sc.IsIbelink = true
	}
}

// grantExtraNonceRange derives three sibling extranonces for firmware that
// mines several nonce ranges from a single connection.
func (sc *Client) grantExtraNonceRange() {
	sc.ExtraNonce1_1 = addBits(sc.ExtraNonce1, 1)
	sc.ExtraNonce1_2 = addBits(sc.ExtraNonce1, 2)
	sc.ExtraNonce1_3 = addBits(sc.ExtraNonce1, 3)
}

func (sc *Client) HandleSubscribe(message *daemons.JsonRpcRequest) {
	if len(message.Params) != 0 {
		sc.setSoftware(trimQuotes(string(message.Params[0])))
	} else {
		sc.setSoftware("NotFound")
	}

	sc.detectMinerQuirks()

	// Subscribe response + extranonce assignment, in the dialect the miner
	// expects. The short sleeps keep firmware happy that cannot handle
	// back-to-back messages during the handshake.
	switch {
	case sc.IsAntMiner || sc.IsGoldShell || sc.IsWindminer:
		sc.send(&daemons.JsonAntRpcResponse{
			Id:     message.Id,
			Result: []json.RawMessage{utils.Jsonify(nil), utils.Jsonify(sc.ExtraNonce1), utils.Jsonify(6)},
			Error:  nil,
		})
		time.Sleep(50 * time.Millisecond)
		sc.send(&daemons.JsonRpcRequest{
			Id:     nil,
			Method: "mining.set_extranonce",
			Params: []json.RawMessage{utils.Jsonify(sc.ExtraNonce1), utils.Jsonify(6)},
		})
		if sc.IsWindminer {
			time.Sleep(50 * time.Millisecond)
		}
	case sc.IsIbelink:
		sc.send(&daemons.JsonAntRpcResponse{
			Id:     message.Id,
			Result: []json.RawMessage{utils.Jsonify(true), utils.Jsonify("cgminer/6.0.17")},
			Error:  nil,
		})
		time.Sleep(50 * time.Millisecond)
		sc.send(&daemons.JsonRpcRequest{
			Id:     nil,
			Method: "mining.set_extranonce",
			Params: []json.RawMessage{utils.Jsonify(sc.ExtraNonce1)},
		})
		time.Sleep(50 * time.Millisecond)
	default:
		sc.send(&daemons.JsonRpcResponse{
			Id:      message.Id,
			Version: "2.0",
			Result:  utils.Jsonify([]any{true, "EthereumStratum/1.0.0"}),
			Error:   nil,
		})
		// GPU miners negotiate the extranonce via a follow-up notification.
		software := sc.Software()
		if sc.IsAsic || strings.Contains(software, "IceRiverMiner") {
			sc.send(&daemons.JsonRpcRequest{
				Id:      nil,
				Version: "2.0",
				Method:  "set_extranonce",
				Params:  []json.RawMessage{utils.Jsonify(sc.ExtraNonce1)},
			})
		} else if strings.Contains(software, "teamred") {
			sc.send(&daemons.JsonRpcRequest{
				Id:      nil,
				Version: "2.0",
				Method:  "set_extranonce",
				Params:  []json.RawMessage{utils.Jsonify(sc.ExtraNonce1), utils.Jsonify(6)},
			})
		} else {
			sc.send(&daemons.JsonRpcRequest{
				Id:      nil,
				Version: "2.0",
				Method:  "set_extranonce",
				Params:  []json.RawMessage{utils.Jsonify(sc.ExtraNonce1), utils.Jsonify(2)},
			})
		}
	}
}

func (sc *Client) HandleAuthorize(message *daemons.JsonRpcRequest) {
	if len(message.Params) == 0 {
		sc.disconnect("EmptyAuthorize")
		return
	}
	sc.setWorkerName(trimQuotes(string(message.Params[0])))
	sc.applyLogOverrides()

	authorized := sc.AuthorizeFn(sc.RemoteAddress, sc.ConnectTo, sc.WorkerName())
	sc.IsAuthorized.Store(authorized)
	if !sc.DisableCommonLog.Load() {
		log.Info("Auth:", authorized, " ", sc.WorkerName(), "/", sc.ExtraNonce1, "/", sc.Software(), "/", sc.RemoteAddress)
	}

	if !authorized {
		sc.disconnect("AuthFailed")
		return
	}

	if sc.IsAntMiner || sc.IsWindminer {
		sc.send(&daemons.JsonAntRpcResponse2{
			Id:     message.Id,
			Result: utils.Jsonify(true),
			Error:  nil,
		})
	} else {
		sc.send(&daemons.JsonRpcResponse{
			Id:     message.Id,
			Result: utils.Jsonify(true),
			Error:  nil,
		})
	}

	sc.setInitialDifficulty()
	if sc.subscribeJobBroker() {
		go sc.pullJob()
	}
}

// AuthorizeFn validates the worker name ("wallet.rig", with an optional
// legacy "#suffix" that gets stripped) and applies operator-configured
// address rewrites before checking that the wallet address decodes.
func (sc *Client) AuthorizeFn(ip net.Addr, port int, workerName string) (authorized bool) {
	parts := strings.Split(workerName, ".")
	address := workerName
	rig := ""
	if len(parts) >= 2 {
		address = parts[0]
		rig = parts[1]
		if idx := strings.Index(rig, "#"); idx != -1 {
			rig = rig[:idx]
		}
	}

	if converted, exist := sc.JobManager.Storage.ConvertAddress(address); exist {
		log.Info("Auth convert: "+converted+"("+workerName+")"+"/"+sc.ExtraNonce1+"/"+sc.Software()+"/", ip)
		sc.convertAddress = true
		address = converted
		if len(parts) >= 2 {
			sc.setWorkerName(converted + "." + rig)
		} else {
			sc.setWorkerName(converted)
		}
	} else if !strings.Contains(address, sc.Options.Coin.Name+":") {
		address = sc.Options.Coin.Name + ":" + address
		sc.setWorkerName(sc.Options.Coin.Name + ":" + workerName)
	}

	return utils.DecodeAddress(address, sc.Options.Coin.Name)
}

// addBits returns the hex string with numBits added as an integer, padded
// back to the original width. Used to derive sibling extranonce ranges.
func addBits(hexStr string, numBits int) string {
	hexInt := new(big.Int)
	if _, ok := hexInt.SetString(hexStr, 16); !ok {
		return ""
	}
	hexInt.Add(hexInt, big.NewInt(int64(numBits)))

	newHexStr := hexInt.Text(16)
	if len(newHexStr) < len(hexStr) {
		newHexStr = fmt.Sprintf("%0*s", len(hexStr), newHexStr)
	}
	return newHexStr
}
