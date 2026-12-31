package server

import (
	"sync"
	"testing"
	"time"
)

func TestJobGraceRepeatedInvalidation(t *testing.T) {
	now := time.Unix(100000, 0)
	j := &JobData{CreatedAt: now.Add(-18 * time.Hour), SentAt: now.Add(-18 * time.Hour), BackendName: "alpha", ParentHash: "parent"}
	cfg := &Config{OrdinaryStaleShareGraceMS: 1200, RejectStaleBlockCandidates: true, RecentStaleBlockCandidateSubmitGraceMS: 750}
	c := &client{cfg: cfg}
	first := now.Add(-time.Hour)
	markJobInvalidated(j, first)
	markJobInvalidated(j, now.Add(-100*time.Millisecond))
	if !jobInvalidatedAt(j).Equal(first) {
		t.Error("refresh moved original invalidation time")
	}
	if !shouldRejectInvalidatedJobBeforeHash(c, j, now) || canAcceptStaleOrdinaryShare(cfg, j, "stale-job", now) {
		t.Error("expired share grace reopened")
	}
	d := evaluateStaleBlockCandidateSubmit(lateBlockCandidateInput{cfg: cfg, job: j, now: now, currentTip: "next-parent", jobStaleReason: "stale-job"})
	if d.action == lateBlockCandidateSubmitStale {
		t.Error("expired block submission grace reopened")
	}
}

func TestJobGraceRetainedScope(t *testing.T) {
	resetCleanTemplateRefreshTestState(t)
	start := time.Unix(100000, 0)
	cfg := &Config{OrdinaryStaleShareGraceMS: 1200}
	issue := func(name string) *JobData {
		j := &JobData{CreatedAt: start.Add(-time.Hour), BackendName: name}
		stampJobInvalidationEpochs(j)
		return j
	}
	old, other := issue("alpha"), issue("beta")
	invalidateGeneration("alpha", start)
	if jobInvalidatedByEpoch(other) || !canAcceptStaleOrdinaryShare(cfg, old, "stale-job", start.Add(time.Millisecond)) {
		t.Fatal("first invalidation must be specific to the job backend and preserve its original grace")
	}
	next := issue("alpha")
	later := start.Add(10 * time.Second)
	invalidateGeneration("beta", later)
	if jobInvalidatedByEpoch(next) || canAcceptStaleOrdinaryShare(cfg, old, "stale-job", later) {
		t.Fatal("another backend changed alpha's eligibility")
	}
	invalidateGeneration("", later)
	if canAcceptStaleOrdinaryShare(cfg, old, "stale-job", later) || !canAcceptStaleOrdinaryShare(cfg, next, "stale-job", later) {
		t.Fatal("global invalidation must respect each job's first boundary")
	}
	if !jobInvalidatedAt(next).IsZero() {
		t.Fatal("an epoch alone must not grant a late block submission")
	}
	markJobInvalidated(old, later)
	if !jobInvalidatedAt(old).Equal(start) {
		t.Fatal("late direct invalidation extended retained job grace")
	}
}
func TestJobGraceConcurrentRefresh(t *testing.T) {
	now := time.Unix(100000, 0)
	job := new(JobData)
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); markJobInvalidated(job, now.Add(time.Duration(i)*time.Second)) }()
	}
	wg.Wait()
	if !jobInvalidatedAt(job).Equal(now) {
		t.Fatal("concurrent refreshes lost earliest invalidation")
	}
}
