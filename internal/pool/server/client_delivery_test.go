package server

import (
	"bufio"
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"
)

func TestBoundedMinerDelivery(t *testing.T) {
	var slow, fast clientDelivery
	gate := newSubmissionDrainGate()
	started := make(chan struct{})
	release := make(chan struct{})
	received := make(chan workNotice, 4)
	normal := make(chan uint64, 1)
	send := func(w workNotice) error {
		if w.seq == 1 {
			close(started)
			<-release
		}
		received <- w
		return nil
	}
	slow.enqueue(gate, workNotice{seq: 1}, send)
	<-started
	for i := uint64(2); i <= 4096; i++ {
		slow.enqueue(gate, workNotice{seq: i, clean: i == 2}, send)
	}
	slow.enqueue(gate, workNotice{seq: 64}, send)
	fast.enqueue(gate, workNotice{seq: 4096}, func(w workNotice) error { normal <- w.seq; return nil })
	select {
	case n := <-normal:
		if n != 4096 {
			t.Fatal(n)
		}
	case <-time.After(time.Second):
		t.Fatal("unrelated slow socket blocked work")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if !errors.Is(gate.begin(ctx, "test-drain"), context.Canceled) {
		t.Fatal("drained prematurely")
	}
	close(release)
	ctx, cancel = context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := gate.begin(ctx, "test-drain"); err != nil {
		t.Fatal(err)
	}
	if len(received) != 2 || (<-received).seq != 1 {
		t.Fatal("unbounded or reordered notices")
	}
	if last := <-received; last.seq != 4096 || !last.clean {
		t.Fatal("clean barrier lost")
	}
	if gate.resume("wrong-owner") == nil || gate.resume("test-drain") != nil {
		t.Fatal("bad drain ownership")
	}
}
func TestSlowSocketKeepsHealthResponsive(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	box := &client{conn: a, rw: bufio.NewReadWriter(bufio.NewReader(a), bufio.NewWriter(a))}
	done := make(chan error, 1)
	go func() { done <- writeJSONLineWithTimeout(box, []byte("first"), time.Second) }()
	var first [1]byte
	if _, err := b.Read(first[:]); err != nil {
		t.Fatal(err)
	}
	if !box.mu.TryLock() {
		t.Fatal("slow socket pins shared client state")
	}
	box.mu.Unlock()
	b.Close()
	if <-done == nil {
		t.Fatal("lost write failure")
	}
	if !box.closed {
		t.Fatal("connection not retired")
	}
}
func TestConcurrentMinerEnqueue(t *testing.T) {
	var d clientDelivery
	g := newSubmissionDrainGate()
	var wg sync.WaitGroup
	var last uint64
	for i := 1; i <= 128; i++ {
		wg.Add(1)
		go func(n uint64) {
			defer wg.Done()
			d.enqueue(g, workNotice{seq: n}, func(w workNotice) error {
				if w.seq <= last {
					t.Error("sequence regressed")
				}
				last = w.seq
				return nil
			})
		}(uint64(i))
	}
	wg.Wait()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := g.begin(ctx, "drain-end"); err != nil {
		t.Fatal(err)
	}
	if last != 128 {
		t.Fatal(last)
	}
}
