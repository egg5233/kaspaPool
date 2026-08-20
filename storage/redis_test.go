package storage

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"

	"github.com/egg5233/kaspool/config"
	"github.com/egg5233/kaspool/types"
)

// newTestStorage returns a DB wired to an in-process Redis.
func newTestStorage(t *testing.T) (*DB, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	host, portStr, err := net.SplitHostPort(mr.Addr())
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		t.Fatal(err)
	}
	db, err := NewStorage("kaspa", &config.RedisOptions{Host: host, Port: port}, "kaspa:addr", "test")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Shutdown(2 * time.Second) })
	return db, mr
}

// newDeadStorage returns a DB pointed at a port nothing listens on.
func newDeadStorage(t *testing.T) *DB {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close() // free the port so connections are refused

	db, err := NewStorage("kaspa", &config.RedisOptions{Host: "127.0.0.1", Port: port}, "kaspa:addr", "test")
	if err != nil {
		t.Fatal(err)
	}
	return db
}

func testShare(miner string) types.Share {
	return types.Share{
		Miner:      miner,
		Rig:        "rig1",
		Diff:       8,
		HashDiff:   8,
		RemoteAddr: &net.TCPAddr{IP: net.IPv4(10, 0, 0, 1), Port: 1234},
	}
}

func TestShareWriteLandsInRedis(t *testing.T) {
	db, mr := newTestStorage(t)

	if !db.EnqueueShare(testShare("kaspa:qqminer")) {
		t.Fatal("share was not admitted to an empty queue")
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		if members, err := mr.ZMembers("kaspa:hashrate"); err == nil && len(members) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("share never appeared in kaspa:hashrate")
		}
		time.Sleep(10 * time.Millisecond)
	}
	round, err := mr.ZMembers("kaspa:pplns:roundCurrent")
	if err != nil || len(round) != 1 {
		t.Fatalf("expected 1 roundCurrent entry, got %v (%v)", round, err)
	}
}

func TestInvalidShareRecordedSeparately(t *testing.T) {
	db, mr := newTestStorage(t)

	share := testShare("kaspa:qqminer")
	share.ErrorCode = types.ErrLowDiffShare
	db.EnqueueShare(share)

	deadline := time.Now().Add(2 * time.Second)
	for {
		if members, err := mr.ZMembers("kaspa:invalidHashrate"); err == nil && len(members) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("invalid share never appeared in kaspa:invalidHashrate")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if members, _ := mr.ZMembers("kaspa:pplns:roundCurrent"); len(members) != 0 {
		t.Fatalf("invalid share must not enter the round: %v", members)
	}
}

func TestEnqueueShareRejectsWhenSaturated(t *testing.T) {
	db := newDeadStorage(t)
	defer db.Shutdown(time.Second)
	db.enqueueWait = 50 * time.Millisecond

	// Writers are stuck retrying against a dead Redis; fill the queue.
	share := testShare("kaspa:qqminer")
	rejected := false
	for i := 0; i < shareQueueSize+shareWriterCount+8; i++ {
		if !db.EnqueueShare(share) {
			rejected = true
			break
		}
	}
	if !rejected {
		t.Fatal("EnqueueShare kept admitting shares beyond queue capacity with Redis down")
	}
	if db.droppedShares.Load() == 0 {
		t.Fatal("rejected share was not counted")
	}
}

func TestShutdownDrainsQueuedShares(t *testing.T) {
	db, mr := newTestStorage(t)

	const n = 500
	for i := 0; i < n; i++ {
		if !db.EnqueueShare(testShare("kaspa:qqminer")) {
			t.Fatal("share rejected during test fill")
		}
	}
	db.Shutdown(5 * time.Second)

	members, err := mr.ZMembers("kaspa:hashrate")
	if err != nil {
		t.Fatal(err)
	}
	if len(members) != n {
		t.Fatalf("after Shutdown %d of %d shares were written", len(members), n)
	}
	if db.EnqueueShare(testShare("kaspa:qqminer")) {
		t.Fatal("EnqueueShare admitted a share after Shutdown")
	}
}

func TestShutdownReturnsPromptlyWithRedisDown(t *testing.T) {
	db := newDeadStorage(t)
	for i := 0; i < 32; i++ {
		db.EnqueueShare(testShare("kaspa:qqminer"))
	}
	start := time.Now()
	db.Shutdown(3 * time.Second)
	if elapsed := time.Since(start); elapsed > 3500*time.Millisecond {
		t.Fatalf("Shutdown took %v, retries were not aborted", elapsed)
	}
}

func TestBlockRecordScriptIsIdempotent(t *testing.T) {
	db, mr := newTestStorage(t)

	share := &types.Share{Miner: "kaspa:qqminer"}
	if err := db.RecordBlockFound(share, 12345, "deadbeef"); err != nil {
		t.Fatal(err)
	}

	// Simulate a retry after a partially applied attempt: re-run the exact
	// same record. The counters must not double.
	pending, _ := mr.SMembers("kaspa:blocksPending")
	if len(pending) != 1 {
		t.Fatalf("expected 1 pending block, got %v", pending)
	}
	keys := []string{"kaspa:blocksPending", "kaspa:stats", "kaspa:blocksFound", "kaspa:blocksExplorer", "kaspa:lastBlock", "kaspa:lastBlockTime"}
	explorer, _ := mr.SMembers("kaspa:blocksExplorer")
	last, _ := mr.ZMembers("kaspa:lastBlock")
	lastTime, _ := mr.ZMembers("kaspa:lastBlockTime")
	args := []any{pending[0], share.Miner, explorer[0], float64(1), last[0], float64(1), lastTime[0]}
	for i := 0; i < 2; i++ {
		if err := blockRecordScript.Run(context.Background(), db.Client, keys, args...).Err(); err != nil {
			t.Fatal(err)
		}
	}

	if got := mr.HGet("kaspa:stats", "validBlocks"); got != "1" {
		t.Fatalf("validBlocks double-counted on retry: %s", got)
	}
	if got := mr.HGet("kaspa:blocksFound", share.Miner); got != "1" {
		t.Fatalf("blocksFound double-counted on retry: %s", got)
	}
}

func TestRecordBlockFoundFallsBackToOutbox(t *testing.T) {
	db := newDeadStorage(t)
	defer db.Shutdown(time.Second)
	db.BlockOutboxPath = filepath.Join(t.TempDir(), "outbox.jsonl")

	// Skip the multi-second backoffs for the test.
	saved := blockWriteBackoff
	blockWriteBackoff = nil
	defer func() { blockWriteBackoff = saved }()

	share := &types.Share{Miner: "kaspa:qqminer"}
	if err := db.RecordBlockFound(share, 777, "cafebabe"); err == nil {
		t.Fatal("expected an error with Redis down")
	}

	data, err := os.ReadFile(db.BlockOutboxPath)
	if err != nil {
		t.Fatalf("outbox file missing: %v", err)
	}
	var rec blockRecord
	if err := json.Unmarshal(data, &rec); err != nil {
		t.Fatalf("outbox line is not valid JSON: %v", err)
	}
	if rec.Hash != "cafebabe" || rec.Miner != "kaspa:qqminer" || rec.Bluescore != 777 {
		t.Fatalf("outbox record mismatch: %+v", rec)
	}
	if db.failedBlockWrites.Load() != 1 {
		t.Fatal("failedBlockWrites not counted")
	}
}

func TestHealthReflectsRedisState(t *testing.T) {
	db, mr := newTestStorage(t)

	h := db.Health(context.Background())
	if !h.RedisOK || !h.Healthy() {
		t.Fatalf("expected healthy with live Redis: %+v", h)
	}

	mr.Close()
	h = db.Health(context.Background())
	if h.RedisOK || h.Healthy() {
		t.Fatalf("expected unhealthy with Redis down: %+v", h)
	}
	if h.RedisError == "" {
		t.Fatal("expected a redis error message")
	}
}

func TestHealthyRequiresQueueHeadroom(t *testing.T) {
	h := HealthStatus{RedisOK: true, QueueLen: shareQueueSize, QueueCap: shareQueueSize}
	if h.Healthy() {
		t.Fatal("a saturated queue must report unhealthy")
	}
}
