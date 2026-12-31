package main

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestDefaultListenerDoesNotWaitForSync(t *testing.T) {
	calls := 0
	wait := func(context.Context, time.Duration) error { calls++; return errors.New("syncing") }
	if err := awaitOptionalNodeReady(context.Background(), 0, wait); err != nil || calls != 0 {
		t.Fatalf("default waited: calls=%d err=%v", calls, err)
	}
	if err := awaitOptionalNodeReady(context.Background(), time.Millisecond, wait); err == nil || calls != 1 {
		t.Fatalf("explicit wait not honored: calls=%d err=%v", calls, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := awaitOptionalNodeReady(ctx, 0, wait); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled startup: %v", err)
	}
}
