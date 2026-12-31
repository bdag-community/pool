package server

import (
	"sync"
	"sync/atomic"
	"time"
)

// Each broadcast shares two one-shot clocks with its per-client copies.
// Retained jobs can observe the first invalidation of their own generation
// without scanning old jobs or using a later event from another backend.
type jobGraceStarts struct {
	all, backend *atomic.Int64
}

var generationMu sync.Mutex
var generationEnds = make(map[string]*atomic.Int64)

func generationEndLocked(scope string) *atomic.Int64 {
	if generationEnds[scope] == nil {
		generationEnds[scope] = new(atomic.Int64)
	}
	return generationEnds[scope]
}

func stampJobInvalidationEpochs(job *JobData) {
	if job == nil {
		return
	}
	generationMu.Lock()
	defer generationMu.Unlock()
	job.InvalidationEpoch = miningWork.currentInvalidationEpoch()
	job.BackendInvalidationEpoch = miningWork.backendInvalidationEpoch(job.BackendName)
	job.graceStarts = jobGraceStarts{generationEndLocked(""), generationEndLocked(job.BackendName)}
}

func invalidateGeneration(scope string, now time.Time) {
	generationMu.Lock()
	defer generationMu.Unlock()
	if end := generationEnds[scope]; end != nil {
		end.Store(now.UnixNano())
		delete(generationEnds, scope)
	}
	miningWork.incrementInvalidationEpoch(scope)
}

func firstInvalidation(job *JobData, ns int64) time.Time {
	for _, end := range []*atomic.Int64{job.graceStarts.all, job.graceStarts.backend} {
		if end != nil {
			if v := end.Load(); v > 0 && (ns <= 0 || v < ns) {
				ns = v
			}
		}
	}
	if ns <= 0 {
		return time.Time{}
	}
	return time.Unix(0, ns)
}

func backendInvalidationEpoch(name string) uint64 {
	return miningWork.backendInvalidationEpoch(name)
}

func incrementBackendInvalidationEpoch(name string) uint64 {
	if name == "" {
		return 0
	}
	before := miningWork.backendInvalidationEpoch(name)
	invalidateGeneration(name, time.Now())
	return before + 1
}

func jobInvalidatedByEpoch(job *JobData) bool {
	return miningWork.jobInvalidatedByEpoch(job)
}

func markJobInvalidated(job *JobData, now time.Time) {
	if job == nil {
		return
	}
	if now.IsZero() {
		now = time.Now()
	}
	// A retry can shorten an interval if an earlier event was delivered
	// out of order. It must never start a new grace period for the same job.
	ns := now.UnixNano()
	for old := job.invalidatedAt.Load(); old == 0 || ns < old; old = job.invalidatedAt.Load() {
		if job.invalidatedAt.CompareAndSwap(old, ns) {
			break
		}
	}
	job.stale.Store(true)
	job.invalidated.Store(true)
}

func jobInvalidatedAt(job *JobData) time.Time {
	if job == nil {
		return time.Time{}
	}
	ns := job.invalidatedAt.Load()
	if ns <= 0 {
		return time.Time{}
	}
	return firstInvalidation(job, ns)
}
