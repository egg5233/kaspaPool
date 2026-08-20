package stratum

import (
	"fmt"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/kaspanet/kaspad/app/appmessage"

	"github.com/egg5233/kaspool/daemons"
	"github.com/egg5233/kaspool/jobs"
	"github.com/egg5233/kaspool/types"
	"github.com/egg5233/kaspool/utils"
)

// HandleSubmit runs on the socket goroutine: shares are validated
// synchronously (hashing one header is cheap) and only the Redis write is
// deferred to the bounded storage queue, so a slow backend can neither
// spawn unbounded goroutines nor race on per-client state.
func (sc *Client) HandleSubmit(message *daemons.JsonRpcRequest) {
	// Reject unauthorized submitters outright to avoid hash floods.
	if !sc.IsAuthorized.Load() {
		sc.disconnect("SubmitWithoutAuth")
		return
	}

	if len(message.Params) < 3 {
		return
	}

	if sc.WorkerName() == "" {
		sc.setWorkerName(trimQuotes(string(message.Params[0])))
	}
	if !strings.Contains(sc.WorkerName(), sc.Options.Coin.Name+":") {
		sc.setWorkerName(sc.Options.Coin.Name + ":" + sc.WorkerName())
	}

	useName := utils.RawJsonToString(message.Params[0])
	if sc.convertAddress {
		useName = sc.WorkerName()
	}

	submittedJobId := utils.RawJsonToString(message.Params[1])
	submittedNonce := utils.RawJsonToString(message.Params[2])

	if !sc.RegisterSubmit(submittedJobId, submittedNonce, true) {
		if !sc.DisableCommonLog.Load() {
			log.Info(sc.WorkerName(), "'s share is duplicate ", submittedJobId, " ", submittedNonce)
		}
		sc.LastDuplicate = time.Now()
		sc.send(&daemons.JsonRpcResponse{
			Id:     message.Id,
			Result: utils.Jsonify(nil),
			Error: &daemons.JsonRpcError{
				Code:    22,
				Message: "duplicate share",
			},
		})
		return
	}

	sc.ProcessSubmit(useName, submittedJobId, submittedNonce, func(share *types.Share) {
		// Ignore errors in the first seconds after connect: miners often
		// submit against a job from a previous connection.
		if share.ErrorCode != 0 && time.Since(sc.ConnectedTime).Seconds() < 10 {
			return
		}
		share.IsAsic = sc.IsAsic

		// Queue the share for accounting BEFORE acknowledging it: the miner
		// must never be told "accepted" for work that was not admitted for
		// credit. If storage rejects a valid share (Redis saturated or
		// shutting down), reject it explicitly instead — and don't count it
		// against the miner's ban stats, since the failure is the pool's.
		admitted := sc.putShareToStorage(*share)
		if !admitted && share.ErrorCode == 0 {
			share.ErrorCode = types.ErrStorageUnavailable
			sc.respondToShare(message, share)
			sc.retargetAfterShare(share)
			return
		}

		sc.respondToShare(message, share)
		sc.retargetAfterShare(share)
		sc.AddShareCount(share.ErrorCode == 0)
	})
}

// respondToShare sends the miner the stratum result for a processed share.
func (sc *Client) respondToShare(message *daemons.JsonRpcRequest, share *types.Share) {
	if share.ErrorCode == 0 {
		if sc.IsAsic || sc.IsAntMiner {
			sc.send(&daemons.JsonRpcResponse{Id: message.Id, Result: utils.Jsonify(true)})
		} else {
			sc.send(&daemons.JsonRpcResponse{Id: message.Id, Version: "2.0", Result: utils.Jsonify(true)})
		}
		return
	}

	errParams := &daemons.JsonRpcError{
		Code:    int(share.ErrorCode),
		Message: share.ErrorCode.String(),
	}
	if !sc.DisableCommonLog.Load() {
		if share.ErrorCode != types.ErrLowDiffShare || sc.EnableSpecialLog.Load() {
			log.Warn(sc.WorkerName(), "'s share is invalid: ", errParams.Message)
		}
	}
	if sc.IsAsic || sc.IsAntMiner {
		sc.send(&daemons.JsonRpcResponse{Id: message.Id, Result: utils.Jsonify(nil), Error: errParams})
	} else {
		sc.send(&daemons.JsonRpcResponse{Id: message.Id, Version: "2.0", Result: utils.Jsonify(false), Error: errParams})
	}
}

// retargetAfterShare runs vardiff on a valid share and flushes any pending
// difficulty change to the miner.
func (sc *Client) retargetAfterShare(share *types.Share) {
	if share.ErrorCode == 0 && sc.VarDiff != nil && sc.CurrentDifficulty != nil {
		currentDiff := sc.CurrentDifficulty.DiffValue
		var nextDiff float64
		if sc.IsAsic {
			nextDiff = sc.VarDiff.CalcNextDiff_asic(currentDiff, sc.Software())
		} else {
			nextDiff = sc.VarDiff.CalcNextDiff(currentDiff)
		}
		if nextDiff != currentDiff && nextDiff != 0 {
			sc.EnqueueNextDifficulty(nextDiff)
		}
	}

	if sc.PendingDifficulty > 0 && sc.SendDifficulty(sc.PendingDifficulty, false) {
		sc.PendingDifficulty = 0
	}
}

// ProcessSubmit validates a submitted nonce against the referenced job:
// checks the extranonce prefix, recomputes the header hash, and classifies
// the result as a block candidate, a valid share, a stale share, or an
// invalid one. The outcome is reported through blockCb.
func (sc *Client) ProcessSubmit(
	workerName string,
	submittedJobId string,
	submittedNonce string,
	blockCb func(*types.Share)) {
	miner, rig := splitWorkerName(workerName)
	if !strings.Contains(miner, sc.Options.Coin.Name+":") {
		miner = sc.Options.Coin.Name + ":" + miner
	}
	if strings.Count(miner, ":") > 1 {
		return
	}
	rig = strings.ReplaceAll(rig, ":", "")

	jobId := parseJobId(submittedJobId)
	job := sc.JobManager.JobAt(jobId)
	if job.JobId == 0 {
		blockCb(&types.Share{
			JobId:      jobId,
			RemoteAddr: sc.RemoteAddress,
			Miner:      miner,
			Rig:        rig,
			ErrorCode:  types.ErrJobNotFound,
		})
		return
	}

	// Reassemble the full 16-hex-digit nonce: short submissions carry only
	// extranonce2 and get our extranonce1 prefixed; full-width submissions
	// must start with one of the extranonce ranges we assigned.
	hexNonce := strings.Replace(submittedNonce, "0x", "", 1)
	if sc.ExtraNonce1 != "" {
		extranonce2Len := 16 - len(sc.ExtraNonce1)
		if len(submittedNonce) <= extranonce2Len {
			hexNonce = sc.ExtraNonce1 + fmt.Sprintf("%0*s", extranonce2Len, submittedNonce)
		} else if !strings.HasPrefix(hexNonce, sc.ExtraNonce1) &&
			!strings.HasPrefix(hexNonce, sc.ExtraNonce1_1) &&
			!strings.HasPrefix(hexNonce, sc.ExtraNonce1_2) &&
			!strings.HasPrefix(hexNonce, sc.ExtraNonce1_3) {
			if time.Since(sc.ConnectedTime).Seconds() < 10 {
				return
			}
			blockCb(&types.Share{
				JobId:      jobId,
				RemoteAddr: sc.RemoteAddress,
				Miner:      miner,
				Rig:        rig,
				Port:       sc.ConnectTo,
				ErrorCode:  types.ErrIncorrectExtraNonce2Size,
			})
			return
		}
	}

	// How far the job lags behind the chain tip, in DAA score (~1/second).
	currentDAAScore, ok := sc.JobManager.CurrentDAAScore()
	if !ok || currentDAAScore < job.DAAScore {
		currentDAAScore = job.DAAScore // avoid uint64 underflow
	}
	tipDiff := currentDAAScore - job.DAAScore

	nonceVal, err := strconv.ParseUint(hexNonce, 16, 64)
	if err != nil {
		blockCb(&types.Share{
			JobId:      jobId,
			RemoteAddr: sc.RemoteAddress,
			Miner:      miner,
			Rig:        rig,
			Port:       sc.ConnectTo,
			ErrorCode:  types.ErrIncorrectNonceSize,
		})
		return
	}

	returnShare := &types.Share{
		JobId:      jobId,
		RemoteAddr: sc.RemoteAddress,
		Miner:      miner,
		Rig:        rig,
		Diff:       sc.CurrentDifficulty.DiffValue,
		HashDiff:   sc.CurrentDifficulty.DiffValue,
		Port:       sc.ConnectTo,
		Solo:       sc.SOLO,
		Tip:        float64(tipDiff),
	}

	headerHash, shareDiff := sc.shareDifficulty(job, nonceVal)

	if isBlockCandidate(job.Target, headerHash, shareDiff, sc.JobManager.Storage.NetDiff()) {
		log.Warn("Found Block by ", sc.WorkerName(), " ", sc.ExtraNonce1, " tip diff:", tipDiff)
		sc.submitFoundBlock(job, returnShare, nonceVal, blockCb)
		return
	}

	// Shares against a job older than the stale limit are credited at half
	// difficulty rather than rejected.
	staleLimit := uint64(4)
	if sc.IsAsic {
		staleLimit = 5
	}

	if shareDiff < sc.CurrentDifficulty.DiffValue {
		if shareDiff < sc.PreviousDifficulty.DiffValue {
			if sc.IsAsic || sc.IsAntMiner {
				sc.recoverStaleShare(returnShare, nonceVal, hexNonce, tipDiff, blockCb)
			} else {
				returnShare.ErrorCode = types.ErrLowDiffShare
				blockCb(returnShare)
			}
			return
		}
		// Meets the previous difficulty but not the current one: the miner
		// likely answered before our retarget reached it.
		if tipDiff > staleLimit {
			returnShare.Diff = sc.PreviousDifficulty.DiffValue / 2
			returnShare.HashDiff = sc.PreviousDifficulty.DiffValue
		}
		blockCb(returnShare)
		return
	}

	if tipDiff > staleLimit {
		returnShare.Diff = sc.CurrentDifficulty.DiffValue / 2
		returnShare.HashDiff = sc.CurrentDifficulty.DiffValue
	}
	blockCb(returnShare)
}

// recoverStaleShare re-checks the nonce against every retained job:
// IceRiver-family firmware occasionally submits work against an already
// replaced job id, so a "low difficulty" share may in fact be valid — or
// even a block — for one of the previous jobs.
func (sc *Client) recoverStaleShare(returnShare *types.Share, nonceVal uint64, hexNonce string, tipDiff uint64, blockCb func(*types.Share)) {
	var recoveredDiff float64
	for _, candidate := range sc.JobManager.RecentJobsSnapshot() {
		headerHash, candidateDiff := sc.shareDifficulty(candidate, nonceVal)
		if isBlockCandidate(candidate.Target, headerHash, candidateDiff, sc.JobManager.Storage.NetDiff()) {
			log.Warn("IceRiver Fix: Found Block by ", sc.WorkerName(), " ", sc.ExtraNonce1, " tip diff:", tipDiff)
			// Return: submitFoundBlock reports through blockCb itself, and
			// falling through would invoke the callback a second time.
			sc.submitFoundBlock(candidate, returnShare, nonceVal, blockCb)
			return
		}
		if candidateDiff >= sc.CurrentDifficulty.DiffValue &&
			sc.RegisterSubmit(fmt.Sprintf("%d", candidate.JobId), hexNonce, false) {
			recoveredDiff = candidateDiff
			break
		}
	}

	if recoveredDiff >= sc.CurrentDifficulty.DiffValue {
		returnShare.Diff = sc.CurrentDifficulty.DiffValue / 2
		returnShare.HashDiff = sc.CurrentDifficulty.DiffValue
		blockCb(returnShare)
		return
	}

	if sc.EnableSpecialLog.Load() {
		log.Warn("IceRiver Fixed fail ", sc.WorkerName(), " ", sc.ExtraNonce1)
	}
	returnShare.Diff = 0
	returnShare.HashDiff = sc.CurrentDifficulty.DiffValue
	returnShare.ErrorCode = types.ErrLowDiffShare
	blockCb(returnShare)
}

// shareDifficulty hashes the job header with the submitted nonce and
// returns the hash plus the achieved difficulty relative to maxTarget.
func (sc *Client) shareDifficulty(job jobs.Job, nonceVal uint64) (*big.Int, float64) {
	b, _ := sc.JobManager.Hasher.Compute(job.Header, job.GetBlockTemplate.Block.Header.Timestamp, nonceVal)
	headerHash := new(big.Int).SetBytes(b)
	diff, _ := new(big.Float).Quo(maxTarget, new(big.Float).SetInt(headerHash)).Float64()
	return headerHash, diff
}

// submitFoundBlock stamps the winning nonce into the job's block template
// and submits it upstream, reporting the outcome through cb. It runs
// synchronously: found blocks are rare and the daemon RPC has a short
// timeout, so blocking the submit path briefly is preferable to touching
// per-client state from another goroutine.
func (sc *Client) submitFoundBlock(job jobs.Job, share *types.Share, nonceVal uint64, cb func(*types.Share)) {
	converted, err := appmessage.RPCBlockToDomainBlock(job.GetBlockTemplate.Block)
	if err != nil {
		log.Error("block conversion failed: ", err)
		share.ErrorCode = types.ErrSubmitRejected
		cb(share)
		return
	}
	mutableHeader := converted.Header.ToMutable()
	mutableHeader.SetNonce(nonceVal)
	if err := sc.JobManager.Submit(share, *converted, mutableHeader, job.DMIndex); err != nil {
		share.ErrorCode = types.ErrSubmitRejected
	}
	cb(share)
}

// splitWorkerName splits "wallet.rig#canAddress" into wallet and rig,
// dropping the optional candidate-address suffix from the rig.
func splitWorkerName(workerName string) (miner, rig string) {
	names := strings.Split(workerName, ".")
	if len(names) < 2 {
		return names[0], "unknown"
	}
	miner, rig = names[0], names[1]
	if canParts := strings.Split(rig, "#"); len(canParts) == 2 {
		rig = strings.ReplaceAll(rig, "#"+canParts[1], "")
	}
	return miner, rig
}

// parseJobId accepts the hex ids we broadcast, falling back to decimal for
// miners that echo the id back in base 10.
func parseJobId(submitted string) int {
	if v, err := strconv.ParseInt(submitted, 16, 32); err == nil {
		return int(v)
	}
	v, _ := strconv.Atoi(submitted)
	return v
}

// isBlockCandidate reports whether a share solves the network target. The
// job target is authoritative; the netDiff comparison is a safety net for
// jobs whose target lags the chain, and it is ignored until the stats loop
// has actually learned the network difficulty — with netDiff still at its
// startup value of 0, every share would otherwise enter the found-block
// path and be rejected upstream instead of credited normally.
func isBlockCandidate(target, headerHash *big.Int, shareDiff, netDiff float64) bool {
	return target.Cmp(headerHash) >= 0 || (netDiff > 0 && shareDiff > netDiff)
}

// putShareToStorage queues the share for Redis accounting, reporting
// whether it was admitted.
func (sc *Client) putShareToStorage(share types.Share) bool {
	return sc.JobManager.Storage.EnqueueShare(share)
}

// AddShareCount tracks the valid/invalid ratio and disconnects miners whose
// invalid share percentage crosses the banning threshold.
func (sc *Client) AddShareCount(shareValid bool) bool {
	if sc.isDisconnecting() || sc.Shares == nil {
		return false
	}
	if shareValid {
		sc.Shares.Valid++
		sc.Shares.AllValid++
		return false
	}

	sc.Shares.Invalid++
	if sc.Options.Banning == nil {
		return false
	}
	if sc.Shares.TotalShares() >= sc.Options.Banning.CheckThreshold {
		if sc.Shares.BadPercent() < sc.Options.Banning.InvalidPercent {
			sc.Shares.Reset()
		} else {
			sc.disconnect("TooManyInvalid")
			return true
		}
	}
	return false
}

// RegisterSubmit remembers jobId+nonce pairs and reports duplicates.
func (sc *Client) RegisterSubmit(jobid string, nonce string, appendToRecord bool) bool {
	sc.ShareLock.Lock()
	defer func() {
		if len(sc.Submits) > 100 {
			sc.Submits = nil
		}
		sc.ShareLock.Unlock()
	}()

	key := strings.ToLower(jobid + nonce)
	if slices.Contains(sc.Submits, key) {
		return false
	}
	if appendToRecord {
		sc.Submits = append(sc.Submits, key)
	}
	return true
}
