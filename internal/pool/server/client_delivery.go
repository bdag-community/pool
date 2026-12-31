package server

import "sync"

// Only notifications may be superseded. Submission replies are never coalesced.
type workNotice struct {
	notify []interface{}
	job    *JobData
	seq    uint64
	id     string
	clean  bool
}
type clientDelivery struct {
	mu      sync.Mutex
	running bool
	pending *workNotice
	last    uint64
	send    sync.Mutex
	sent    uint64
}

// The queue holds at most one in-flight notice and one replacement per
// client. A queued clean boundary remains clean across later refreshes.
// The drain lease starts before scheduling and covers the entire batch.
func (d *clientDelivery) enqueue(g *submissionDrainGate, w workNotice, deliver func(workNotice) error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if w.seq < d.last {
		return
	}
	if d.running {
		if d.pending != nil && d.pending.clean {
			w.clean = true
		}
		d.last = w.seq
		d.pending = &w
		return
	}
	leave, err := g.enterPublication()
	if err != nil {
		return
	}
	d.running = true
	d.last = w.seq
	go func(current workNotice) {
		defer leave()
		for {
			err := deliver(current)
			d.mu.Lock()
			if err != nil || d.pending == nil {
				d.pending = nil
				d.running = false
				d.mu.Unlock()
				return
			}
			current = *d.pending
			d.pending = nil
			d.mu.Unlock()
		}
	}(w)
}

func (c *client) deliverNotice(w workNotice) error {
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return nil
	}
	clean := preserveNotifyClean
	if w.clean {
		clean = forceNotifyCleanTrue
	}
	return pushJobToClient(c, w.notify, w.job, w.seq, w.id, clean)
}
