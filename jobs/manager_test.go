package jobs

import (
	"testing"

	"github.com/kaspanet/kaspad/app/appmessage"
)

func templateWithDAAScore(score uint64) appmessage.GetBlockTemplateResponseMessage {
	return appmessage.GetBlockTemplateResponseMessage{
		Block: &appmessage.RPCBlock{
			Header: &appmessage.RPCBlockHeader{
				Bits:     0x1e7fffff,
				DAAScore: score,
			},
		},
	}
}

func TestCreateNewJobFirstIdIsNotSentinel(t *testing.T) {
	jm := NewJobManager(nil, nil, nil)
	job := jm.CreateNewJob(templateWithDAAScore(1), []byte{0x01}, 0)
	if job.JobId == 0 {
		t.Fatal("first job must not use JobId 0: 0 is the no-job sentinel")
	}
	if got := jm.JobAt(job.JobId); got.JobId != job.JobId {
		t.Fatalf("JobAt(%d).JobId = %d, want %d", job.JobId, got.JobId, job.JobId)
	}
}

func TestJobAtRejectsInvalidIds(t *testing.T) {
	jm := NewJobManager(nil, nil, nil)
	jm.CreateNewJob(templateWithDAAScore(1), []byte{0x01}, 0)

	for _, id := range []int{0, -1, -8} {
		if got := jm.JobAt(id); got.JobId != 0 {
			t.Errorf("JobAt(%d).JobId = %d, want 0 (no job)", id, got.JobId)
		}
	}
}

func TestJobAtRejectsOverwrittenRingSlot(t *testing.T) {
	jm := NewJobManager(nil, nil, nil)
	first := jm.CreateNewJob(templateWithDAAScore(1), []byte{0x01}, 0)
	// Fill the ring until the first job's slot is reused.
	for i := 0; i < Maxjobs; i++ {
		jm.CreateNewJob(templateWithDAAScore(uint64(i+2)), []byte{byte(i + 2)}, 0)
	}

	got := jm.JobAt(first.JobId)
	if got.JobId != 0 {
		t.Fatalf("JobAt(%d) returned JobId %d from a reused slot, want 0 (no job)", first.JobId, got.JobId)
	}
}

func TestCurrentDAAScore(t *testing.T) {
	jm := NewJobManager(nil, nil, nil)
	if _, ok := jm.CurrentDAAScore(); ok {
		t.Fatal("CurrentDAAScore should report ok=false before the first job")
	}
	jm.CreateNewJob(templateWithDAAScore(42), []byte{0x01}, 0)
	score, ok := jm.CurrentDAAScore()
	if !ok || score != 42 {
		t.Fatalf("CurrentDAAScore = (%d, %t), want (42, true)", score, ok)
	}
}

func TestRecentJobsSnapshotSkipsEmptySlots(t *testing.T) {
	jm := NewJobManager(nil, nil, nil)
	jm.CreateNewJob(templateWithDAAScore(1), []byte{0x01}, 0)
	jm.CreateNewJob(templateWithDAAScore(2), []byte{0x02}, 0)

	jobs := jm.RecentJobsSnapshot()
	if len(jobs) != 2 {
		t.Fatalf("RecentJobsSnapshot returned %d jobs, want 2", len(jobs))
	}
	for _, j := range jobs {
		if j.JobId == 0 {
			t.Error("snapshot contains an empty slot")
		}
	}
}
