package storage

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net"
	"os"
	"sync"
	"time"

	"github.com/egg5233/kaspool/config"
	"github.com/egg5233/kaspool/daemons"
	"github.com/egg5233/kaspool/types"

	"github.com/go-redis/redis/v8"
	logging "github.com/ipfs/go-log/v2"
	"github.com/kaspanet/kaspad/app/appmessage"
	"go.uber.org/atomic"
)

var log = logging.Logger("storage")

const (
	// shareQueueSize bounds the number of shares waiting to be written to
	// Redis. When it fills, EnqueueShare applies bounded backpressure and
	// then reports rejection to the submit path instead of dropping shares
	// silently: the miner must never be told "accepted" for uncredited work.
	shareQueueSize   = 16384
	shareWriterCount = 4

	// defaultEnqueueWait is how long the submit path may block waiting for
	// queue space before the share is rejected back to the miner.
	defaultEnqueueWait = 2 * time.Second

	// defaultBlockOutboxPath collects found-block records that could not be
	// written to Redis even after retries, so operators can credit them
	// manually. A found block is worth too much to exist only in a log line.
	defaultBlockOutboxPath = "failed-block-records.jsonl"
)

// shareWriteBackoff paces retries of a failed share write. Writers blocked
// in retries fill the queue, which surfaces as backpressure on the submit
// path and as unhealthiness in Health().
var shareWriteBackoff = []time.Duration{250 * time.Millisecond, 1 * time.Second, 4 * time.Second}

// blockWriteBackoff paces retries of found-block accounting, which runs off
// the submit path and can afford to try longer.
var blockWriteBackoff = []time.Duration{500 * time.Millisecond, 2 * time.Second, 5 * time.Second, 15 * time.Second}

type DB struct {
	*redis.Client
	coin      string
	netDiff   atomic.Float64
	netReward float64

	convertLock        sync.RWMutex
	addressConvertList map[string]string

	shareQueue  chan types.Share
	writersDone sync.WaitGroup
	enqueueWait time.Duration

	// closeLock serializes EnqueueShare against Shutdown so a share is never
	// sent on a closed queue; quit aborts retry backoffs during shutdown.
	closeLock sync.RWMutex
	closed    bool
	quit      chan struct{}

	droppedShares     atomic.Int64
	failedShareWrites atomic.Int64
	failedBlockWrites atomic.Int64

	// lastStampMilli backs stampShare's unique-timestamp allocator.
	lastStampMilli atomic.Int64

	// BlockOutboxPath is the local fallback file for found-block records
	// that Redis would not accept after retries.
	BlockOutboxPath string

	effort          atomic.Float64
	TemplateAddress string
	TemplateInfo    string
}

func NewStorage(coinName string, options *config.RedisOptions, templateAddr string, templateInfo string) (*DB, error) {
	redisOptions, err := options.ToRedisOptions()
	if err != nil {
		return nil, err
	}
	db := &DB{
		Client:             redis.NewClient(redisOptions),
		coin:               coinName,
		addressConvertList: make(map[string]string),
		shareQueue:         make(chan types.Share, shareQueueSize),
		enqueueWait:        defaultEnqueueWait,
		quit:               make(chan struct{}),
		BlockOutboxPath:    defaultBlockOutboxPath,
		TemplateAddress:    templateAddr,
		TemplateInfo:       templateInfo,
	}
	db.writersDone.Add(shareWriterCount)
	for i := 0; i < shareWriterCount; i++ {
		go db.shareWriter()
	}
	return db, nil
}

// NetDiff is the current network difficulty (0 until the first stats poll).
func (s *DB) NetDiff() float64 {
	return s.netDiff.Load()
}

// ConvertAddress looks up an operator-configured wallet address rewrite.
func (s *DB) ConvertAddress(address string) (string, bool) {
	s.convertLock.RLock()
	defer s.convertLock.RUnlock()
	converted, ok := s.addressConvertList[address]
	return converted, ok
}

// EnqueueShare hands a share to the bounded writer pool and reports whether
// it was admitted. When the queue is full it blocks briefly (backpressure on
// a slow Redis) and then returns false so the submit path can reject the
// share explicitly instead of acknowledging work that will never be credited.
func (s *DB) EnqueueShare(share types.Share) bool {
	if share.ReceivedMilli == 0 {
		share.ReceivedMilli = s.stampShare()
	}

	s.closeLock.RLock()
	defer s.closeLock.RUnlock()
	if s.closed {
		s.droppedShares.Inc()
		return false
	}

	select {
	case s.shareQueue <- share:
		return true
	default:
	}

	timer := time.NewTimer(s.enqueueWait)
	defer timer.Stop()
	select {
	case s.shareQueue <- share:
		return true
	case <-timer.C:
	case <-s.quit:
	}
	if n := s.droppedShares.Inc(); n%1000 == 1 {
		log.Error("share queue full, rejected shares so far: ", n)
	}
	return false
}

// Shutdown stops admitting shares, closes the queue, and waits until the
// writers have drained it — including any write already in flight — up to
// timeout. Pending retry backoffs are aborted so draining stays fast when
// Redis is down.
func (s *DB) Shutdown(timeout time.Duration) {
	s.closeLock.Lock()
	if !s.closed {
		s.closed = true
		close(s.quit)
		close(s.shareQueue)
	}
	s.closeLock.Unlock()

	done := make(chan struct{})
	go func() {
		s.writersDone.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(timeout):
		log.Error("share writers did not drain within ", timeout, ", ", len(s.shareQueue), " queued shares may be lost")
	}
}

// HealthStatus is a point-in-time view of the accounting pipeline, exposed
// through the API so operators and load balancers can see share loss.
type HealthStatus struct {
	RedisOK           bool   `json:"redisOk"`
	RedisError        string `json:"redisError,omitempty"`
	QueueLen          int    `json:"shareQueueLen"`
	QueueCap          int    `json:"shareQueueCap"`
	DroppedShares     int64  `json:"droppedShares"`
	FailedShareWrites int64  `json:"failedShareWrites"`
	FailedBlockWrites int64  `json:"failedBlockWrites"`
}

// Healthy reports whether share accounting can currently be trusted: Redis
// answers and the queue is not about to reject shares.
func (h HealthStatus) Healthy() bool {
	return h.RedisOK && h.QueueLen < h.QueueCap*9/10
}

// Health probes Redis and snapshots the writer counters.
func (s *DB) Health(ctx context.Context) HealthStatus {
	h := HealthStatus{
		QueueLen:          len(s.shareQueue),
		QueueCap:          shareQueueSize,
		DroppedShares:     s.droppedShares.Load(),
		FailedShareWrites: s.failedShareWrites.Load(),
		FailedBlockWrites: s.failedBlockWrites.Load(),
	}
	pingCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := s.Ping(pingCtx).Err(); err != nil {
		h.RedisError = err.Error()
	} else {
		h.RedisOK = true
	}
	return h
}

func (s *DB) shareWriter() {
	defer s.writersDone.Done()
	for share := range s.shareQueue {
		s.writeShareWithRetry(share)
	}
}

// writeShareWithRetry builds the share's Redis records once — so every
// attempt writes byte-identical members and a retry after a partial failure
// cannot double-count — and retries with backoff until the write lands or
// the attempts are exhausted.
func (s *DB) writeShareWithRetry(share types.Share) {
	if share.ErrorCode == 0 {
		if netDiff := s.netDiff.Load(); netDiff > 0 {
			s.effort.Add(share.Diff / netDiff)
		}
	}

	rec := s.buildShareRecord(share)
	err := s.execShareRecord(rec)
	for _, backoff := range shareWriteBackoff {
		if err == nil {
			return
		}
		if !s.sleepUnlessQuit(backoff) {
			break
		}
		err = s.execShareRecord(rec)
	}
	if err == nil {
		return
	}
	if n := s.failedShareWrites.Inc(); n%100 == 1 {
		log.Error("share write failed after retries (", n, " failed so far): ", err)
	}
}

// stampShare returns the share's admission timestamp in milliseconds,
// guaranteed unique and strictly increasing within this process. Redis
// members are derived from it, so two shares from the same miner in the
// same millisecond must not share a stamp — identical ZSET members would
// be deduplicated and one share would silently lose its credit.
func (s *DB) stampShare() int64 {
	now := time.Now().UnixMilli()
	for {
		last := s.lastStampMilli.Load()
		next := now
		if next <= last {
			next = last + 1
		}
		if s.lastStampMilli.CAS(last, next) {
			return next
		}
	}
}

// sleepUnlessQuit waits for d, returning false immediately when the DB is
// shutting down.
func (s *DB) sleepUnlessQuit(d time.Duration) bool {
	select {
	case <-time.After(d):
		return true
	case <-s.quit:
		return false
	}
}

// shareRecord is a share's fully rendered Redis write: member strings are
// derived from the share's admission timestamp, never from time.Now() at
// write time, so retries are idempotent.
type shareRecord struct {
	valid    bool
	hashKey  string
	hashZ    redis.Z
	roundKey string
	roundZ   redis.Z
}

func (s *DB) buildShareRecord(share types.Share) shareRecord {
	recordString := share.Miner
	if len(share.Rig) > 0 {
		recordString += "."
		recordString += share.Rig
	}
	tableName := s.coin
	if share.Solo {
		tableName += "-solo"
	}
	ip := remoteIP(share.RemoteAddr)

	rec := shareRecord{valid: share.ErrorCode == 0}
	if rec.valid {
		rec.hashKey = tableName + ":hashrate"
		rec.hashZ = redis.Z{
			Score:  float64(share.ReceivedMilli / 1000),
			Member: fmt.Sprintf("%f:%s:%d:%s", share.HashDiff, recordString, share.ReceivedMilli, ip),
		}
		rec.roundKey = fmt.Sprintf("%s:pplns:roundCurrent", tableName)
		rec.roundZ = redis.Z{
			Score:  float64(share.ReceivedMilli),
			Member: fmt.Sprintf("%f:%f:%s:%d", s.netDiff.Load(), share.Diff, recordString, share.ReceivedMilli),
		}
		return rec
	}
	rec.hashKey = tableName + ":invalidHashrate"
	rec.hashZ = redis.Z{
		Score:  float64(share.ReceivedMilli / 1000),
		Member: fmt.Sprintf("%f:%s:%d:%s", share.HashDiff, recordString, share.ReceivedMilli, ip),
	}
	return rec
}

func (s *DB) execShareRecord(rec shareRecord) error {
	ctx := context.Background()
	pipe := s.Pipeline()
	pipe.ZAdd(ctx, rec.hashKey, &rec.hashZ)
	if rec.valid {
		pipe.ZAdd(ctx, rec.roundKey, &rec.roundZ)
	}
	_, err := pipe.Exec(ctx)
	return err
}

// remoteIP extracts the printable IP of a share's origin without assuming
// the concrete net.Addr type.
func remoteIP(addr net.Addr) string {
	switch a := addr.(type) {
	case *net.TCPAddr:
		return a.IP.String()
	case nil:
		return ""
	default:
		host, _, err := net.SplitHostPort(addr.String())
		if err != nil {
			return addr.String()
		}
		return host
	}
}

// blockRecordScript applies a found block's accounting exactly once: the
// blocksPending SADD doubles as the idempotency key, so a retry after a
// partially applied attempt cannot double-increment the counters.
var blockRecordScript = redis.NewScript(`
if redis.call('SADD', KEYS[1], ARGV[1]) == 1 then
	redis.call('HINCRBY', KEYS[2], 'validBlocks', 1)
	redis.call('HINCRBY', KEYS[3], ARGV[2], 1)
	redis.call('SADD', KEYS[4], ARGV[3])
	redis.call('ZADD', KEYS[5], ARGV[4], ARGV[5])
	redis.call('ZADD', KEYS[6], ARGV[6], ARGV[7])
end
return 1
`)

// blockRecord is a found block's fully rendered accounting write, built once
// so retries stay idempotent.
type blockRecord struct {
	Hash      string   `json:"hash"`
	Miner     string   `json:"miner"`
	Bluescore uint64   `json:"bluescore"`
	Keys      []string `json:"keys"`
	Args      []any    `json:"args"`
}

// RecordBlockFound writes the accounting records for a found block. It
// retries with backoff and, if Redis stays unavailable, appends the record
// to BlockOutboxPath so the block can be credited manually — a found block
// must never exist only in a log line.
func (s *DB) RecordBlockFound(share *types.Share, bluescore uint64, hash string) error {
	nowMilli := time.Now().UnixMilli()
	tableName := s.coin

	rec := blockRecord{
		Hash:      hash,
		Miner:     share.Miner,
		Bluescore: bluescore,
		Keys: []string{
			tableName + ":blocksPending",
			tableName + ":stats",
			tableName + ":blocksFound",
			tableName + ":blocksExplorer",
			tableName + ":lastBlock",
			tableName + ":lastBlockTime",
		},
		Args: []any{
			fmt.Sprintf("%s:%s:%d:%d", hash, "tx", bluescore, nowMilli),
			share.Miner,
			fmt.Sprintf("%d:%d:%s:%s:%f:%f:%t", uint64(nowMilli), bluescore, hash, share.Miner, 1.00, s.effort.Load(), false),
			float64(nowMilli / 1000),
			fmt.Sprintf("%s:%s:%s:%d:%d", hash, "tx", share.Miner, bluescore, nowMilli),
			float64(nowMilli / 1000),
			fmt.Sprintf("%d", nowMilli),
		},
	}

	var err error
	for attempt := 0; ; attempt++ {
		if err = blockRecordScript.Run(context.Background(), s.Client, rec.Keys, rec.Args...).Err(); err == nil {
			s.effort.Store(0.0)
			return nil
		}
		if attempt >= len(blockWriteBackoff) {
			break
		}
		if !s.sleepUnlessQuit(blockWriteBackoff[attempt]) {
			break
		}
	}

	s.failedBlockWrites.Inc()
	s.appendBlockOutbox(rec, err)
	return err
}

// appendBlockOutbox durably records a block write that Redis refused, one
// JSON object per line.
func (s *DB) appendBlockOutbox(rec blockRecord, cause error) {
	f, err := os.OpenFile(s.BlockOutboxPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		log.Error("CRITICAL: block ", rec.Hash, " lost: outbox open failed (", err, ") after redis error: ", cause)
		return
	}
	defer f.Close()
	line, _ := json.Marshal(rec)
	if _, err := f.Write(append(line, '\n')); err != nil {
		log.Error("CRITICAL: block ", rec.Hash, " lost: outbox write failed (", err, ") after redis error: ", cause)
		return
	}
	log.Error("block ", rec.Hash, " accounting failed (", cause, "), record appended to ", s.BlockOutboxPath)
}

func (s *DB) StartNetworkStatsLoop(ctx context.Context, kaspadS []*daemons.KaspaApi) {
	for {
		addressConvert, err := s.HGetAll(ctx, s.coin+":addressConvert").Result()
		if err == nil {
			s.convertLock.Lock()
			s.addressConvertList = addressConvert
			s.convertLock.Unlock()
		}
		var template *appmessage.GetBlockTemplateResponseMessage
		var response *appmessage.GetBlockDAGInfoResponseMessage
		for _, kaspa := range kaspadS {
			if kaspa.IsConnected.Load() {
				t, err := kaspa.GetBlockTemplate(s.TemplateAddress, s.TemplateInfo)
				r, err2 := kaspa.GetBlockDAGInfo()
				if err == nil && err2 == nil && t.IsSynced {
					template = t
					response = r
					break
				}
			}
		}

		if template != nil && response != nil {
			tempReward := (float64(template.Block.Transactions[0].Outputs[0].Amount) / (100000000.00000))
			s.netDiff.Store(response.Difficulty / math.Pow(2, 31))
			if tempReward/s.netReward < 1.1 || s.netReward == 0 {
				s.netReward = tempReward
			}
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(10 * time.Second):
		}
	}
}
