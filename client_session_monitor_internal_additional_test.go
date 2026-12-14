package dynamolock

import (
	"context"
	"io"
	"log"
	"testing"
	"time"
)

// These tests directly exercise branches inside lockSessionMonitorChecker that
// are harder to reach through only the public API.

func TestLockSessionMonitorChecker_ExpiredEarlyExit(t *testing.T) {
	t.Parallel()

	c := &Client{
		logger: &contextLoggerAdapter{
			logger: log.New(io.Discard, "", 0),
		},
	}

	lock := &Lock{
		sessionMonitor: &sessionMonitor{safeTime: 0, callback: func() {}},
		lookupTime:     time.Now().Add(-time.Hour),
		leaseDuration:  time.Nanosecond,
	}

	// Should hit immediate isExpired branch and return quickly.
	c.lockSessionMonitorChecker(context.Background(), "mon-expired", lock)
	// Give the goroutine a brief moment to run.
	time.Sleep(10 * time.Millisecond)
}

func TestLockSessionMonitorChecker_ContextCanceled(t *testing.T) {
	t.Parallel()

	c := &Client{
		logger: &contextLoggerAdapter{
			logger: log.New(io.Discard, "", 0),
		},
	}

	lock := &Lock{
		sessionMonitor: &sessionMonitor{safeTime: 10 * time.Second, callback: func() {}},
		lookupTime:     time.Now(),
		leaseDuration:  time.Hour,
	}

	ctx, cancel := context.WithCancel(context.Background())
	c.lockSessionMonitorChecker(ctx, "mon-cancel", lock)
	// Cancel soon so the goroutine returns via ctx.Done() branch.
	time.Sleep(10 * time.Millisecond)
	cancel()
	time.Sleep(10 * time.Millisecond)
}

func TestSessionMonitorCancellationIsPerLock(t *testing.T) {
	t.Parallel()

	c := &Client{
		logger: &contextLoggerAdapter{
			logger: log.New(io.Discard, "", 0),
		},
	}
	newLock := func() *Lock {
		return &Lock{
			partitionKey:   "k",
			sessionMonitor: &sessionMonitor{safeTime: time.Hour, callback: func() {}},
			lookupTime:     time.Now(),
			leaseDuration:  2 * time.Hour,
		}
	}
	previous, current := newLock(), newLock()
	c.tryAddSessionMonitor(previous)
	c.tryAddSessionMonitor(current)

	c.removeKillSessionMonitor(previous)
	deadline := time.Now().Add(time.Second)
	for {
		if _, ok := c.sessionMonitorCancellations.Load(previous); !ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the previous session monitor did not stop")
		}
		time.Sleep(time.Millisecond)
	}
	if _, ok := c.sessionMonitorCancellations.Load(current); !ok {
		t.Fatal("stopping the previous session monitor dropped the current one")
	}
	c.removeKillSessionMonitor(current)
}
