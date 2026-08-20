package jobs

import (
	"bytes"
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/egg5233/kaspool/config"
	"github.com/egg5233/kaspool/daemons"
	"github.com/egg5233/kaspool/storage"
	"github.com/egg5233/kaspool/types"

	logging "github.com/ipfs/go-log/v2"
	"github.com/kaspanet/kaspad/app/appmessage"
	"github.com/kaspanet/kaspad/domain/consensus/model/externalapi"
	"github.com/kaspanet/kaspad/domain/consensus/utils/consensushashing"
	"github.com/sencha-dev/powkit/heavyhash"
)

var log = logging.Logger("jobMgr")

const Maxjobs = 8

type JobManager struct {
	Storage *storage.DB
	Options *config.Options

	// jobLock guards currentJob and recentJobs, which are written by the
	// block-polling goroutine and read from every client's submit path.
	jobLock    sync.RWMutex
	currentJob *Job
	// recentJobs keeps the last Maxjobs jobs so that shares submitted
	// against a slightly stale job can still be validated.
	recentJobs [Maxjobs]Job

	DaemonManagers []*daemons.KaspaApi

	NewBlockEvent chan *Job
	// JobCounter starts handing out ids at 1: JobId 0 is the "no job"
	// sentinel throughout the codebase.
	JobCounter        atomic.Int64
	ParentHash        string
	JobInterval       float64
	SwitchJobInterval float64

	CommonLogDisabledList map[string]string
	SpecialLogEnabledList map[string]string
	SystemLog             map[string]string
	WriteLock             sync.RWMutex

	ProcessTemplateLog atomic.Bool
	LastJobTime        time.Time
	Hasher             *heavyhash.Client
}

func NewJobManager(options *config.Options, dms []*daemons.KaspaApi, storage *storage.DB) *JobManager {
	return &JobManager{
		Options:           options,
		Storage:           storage,
		DaemonManagers:    dms,
		JobCounter:        atomic.Int64{},
		JobInterval:       0.05,
		SwitchJobInterval: 2.5,
		LastJobTime:       time.Now(),
		Hasher:            heavyhash.New(),
	}
}

func (jm *JobManager) FetchDB(ctx context.Context) {
	for {
		// Fetch everything first, then swap under the lock: holding the lock
		// across Redis round-trips would stall readers whenever Redis slows
		// down.
		list, _ := jm.Storage.HGetAll(ctx, "jobInterval").Result()
		interval, _ := strconv.ParseFloat(list["kaspa"], 64)

		list2, _ := jm.Storage.HGetAll(ctx, "switchJobInterval").Result()
		interval2, _ := strconv.ParseFloat(list2["kaspa"], 64)

		commonLogDisabled, _ := jm.Storage.HGetAll(ctx, "kaspa:disableCommonLog").Result()
		specialLogEnabled, _ := jm.Storage.HGetAll(ctx, "kaspa:enableSpecialLog").Result()
		systemLog, _ := jm.Storage.HGetAll(ctx, "kaspa:enableSystemLog").Result()

		jm.WriteLock.Lock()
		if interval != jm.JobInterval {
			jm.JobInterval = interval
			log.Warn("job interval is now ", interval)
		}
		if interval2 != jm.SwitchJobInterval {
			jm.SwitchJobInterval = interval2
			log.Warn("switch interval is now ", interval2)
		}
		jm.CommonLogDisabledList = commonLogDisabled
		jm.SpecialLogEnabledList = specialLogEnabled
		jm.SystemLog = systemLog
		jm.WriteLock.Unlock()

		jm.ProcessTemplateLog.Store(systemLog["ProcessTemplateLog"] == "1")

		select {
		case <-ctx.Done():
			return
		case <-time.After(60 * time.Second):
		}
	}
}

// LogOverrides reports the operator-configured per-wallet logging overrides.
func (jm *JobManager) LogOverrides(wallet string) (disableCommon, enableSpecial bool) {
	jm.WriteLock.RLock()
	defer jm.WriteLock.RUnlock()
	_, disableCommon = jm.CommonLogDisabledList[wallet]
	_, enableSpecial = jm.SpecialLogEnabledList[wallet]
	return disableCommon, enableSpecial
}

// GetSwitchJobInterval returns the stagnant-job threshold in seconds.
func (jm *JobManager) GetSwitchJobInterval() float64 {
	jm.WriteLock.RLock()
	defer jm.WriteLock.RUnlock()
	return jm.SwitchJobInterval
}

func (jm *JobManager) Submit(share *types.Share, block externalapi.DomainBlock, header externalapi.MutableBlockHeader, dmIndex int) error {
	block = externalapi.DomainBlock{
		Header:       header.ToImmutable(),
		Transactions: block.Transactions,
	}
	// Submit through the daemon the template came from, falling back to
	// any synced daemon.
	var err error
	submittedDm := dmIndex
	if !jm.DaemonManagers[dmIndex].IsSynced.Load() {
		for i, dm := range jm.DaemonManagers {
			if dm.IsSynced.Load() {
				submittedDm = i
				break
			}
		}
	}
	_, err = jm.DaemonManagers[submittedDm].SubmitBlock(&block)

	blockhash := consensushashing.BlockHash(&block)
	log.Warn(fmt.Sprintf("Submitted block %s", blockhash))

	if err != nil {
		if strings.Contains(err.Error(), "ErrDuplicateBlock") {
			log.Warn("block rejected, stale dm:%d", submittedDm)
			return fmt.Errorf("block rejected, stale dm:%d", submittedDm)
		} else {
			log.Warn("block rejected, unknown issue (probably bad pow", err.Error())
			return fmt.Errorf("block rejected, bad pow")
		}
	} else {
		log.Info(fmt.Sprintf("dm:%d , block accepted %s", submittedDm, blockhash))
		// Off the submit path so retries never block the miner's socket
		// goroutine; RecordBlockFound itself retries and falls back to the
		// local outbox file, so a Redis outage cannot silently lose a block.
		daaScore := block.Header.DAAScore()
		shareCopy := *share // the submit path keeps mutating the original
		go func() {
			if err := jm.Storage.RecordBlockFound(&shareCopy, daaScore, blockhash.String()); err != nil {
				log.Error("found-block accounting failed for ", blockhash, ": ", err)
			}
		}()
	}

	return nil
}

// CreateNewJob creates a new job when mining new height
func (jm *JobManager) CreateNewJob(rpcData appmessage.GetBlockTemplateResponseMessage, header []byte, dmIndex int) Job {
	idx := jm.JobCounter.Add(1) // first job id is 1; 0 means "no job"

	tmpBlockTemplate := NewJob(
		int(idx),
		rpcData,
		header,
		dmIndex,
	)
	jm.jobLock.Lock()
	jm.currentJob = &tmpBlockTemplate
	jm.recentJobs[idx%Maxjobs] = tmpBlockTemplate
	jm.jobLock.Unlock()
	return tmpBlockTemplate
}

// JobAt returns the retained job a submitted jobId refers to. The zero Job
// (JobId 0) is returned when the id maps to no retained job, including when
// an old id's ring slot has since been overwritten by a newer job.
func (jm *JobManager) JobAt(jobId int) Job {
	if jobId <= 0 {
		return Job{}
	}
	jm.jobLock.RLock()
	defer jm.jobLock.RUnlock()
	job := jm.recentJobs[jobId%Maxjobs]
	if job.JobId != jobId {
		return Job{}
	}
	return job
}

// RecentJobsSnapshot returns a copy of every currently retained job.
func (jm *JobManager) RecentJobsSnapshot() []Job {
	jm.jobLock.RLock()
	defer jm.jobLock.RUnlock()
	jobs := make([]Job, 0, Maxjobs)
	for i := range jm.recentJobs {
		if jm.recentJobs[i].JobId != 0 {
			jobs = append(jobs, jm.recentJobs[i])
		}
	}
	return jobs
}

// CurrentDAAScore reports the DAA score of the newest job; ok is false when
// no job has been created yet.
func (jm *JobManager) CurrentDAAScore() (score uint64, ok bool) {
	jm.jobLock.RLock()
	defer jm.jobLock.RUnlock()
	if jm.currentJob == nil {
		return 0, false
	}
	return jm.currentJob.GetBlockTemplate.Block.Header.DAAScore, true
}

// ProcessTemplate handles the template
func (jm *JobManager) ProcessTemplate(rpcData appmessage.GetBlockTemplateResponseMessage, dmIndex int, reason string) Job {
	header, _ := SerializeBlockHeader(*rpcData.Block)
	if !jm.headerKnown(header) {
		if jm.ProcessTemplateLog.Load() {
			log.Info("newJob from ", dmIndex, " r:", reason)
		}
		jm.LastJobTime = time.Now()
		return jm.CreateNewJob(rpcData, header, dmIndex)
	}
	if jm.ProcessTemplateLog.Load() {
		log.Info("sameJob from ", dmIndex, " r:", reason)
	}
	return Job{JobId: 0}
}

// headerKnown reports whether a serialized header matches any retained job,
// i.e. the template is one we already broadcast.
func (jm *JobManager) headerKnown(header []byte) bool {
	jm.jobLock.RLock()
	defer jm.jobLock.RUnlock()
	if jm.currentJob == nil {
		return false
	}
	for i := range jm.recentJobs {
		if bytes.Equal(header, jm.recentJobs[i].Header) {
			return true
		}
	}
	return false
}
