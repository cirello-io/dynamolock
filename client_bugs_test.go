/*
Copyright 2026 U. Cirello (cirello.io and github.com/cirello-io)

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package dynamolock_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	dynamolock "cirello.io/dynamolock/v5"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func TestIssue56(t *testing.T) {
	t.Parallel()
	svc := dynamodb.NewFromConfig(defaultConfig(t))
	lockClient, err := dynamolock.New(svc,
		"locksIssue56",
		dynamolock.WithLeaseDuration(3*time.Second),
		dynamolock.WithHeartbeatPeriod(100*time.Millisecond),
		dynamolock.WithOwnerName("TestIssue56"),
		dynamolock.WithPartitionKeyName("key"),
	)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = lockClient.CreateTable(context.Background(), "locksIssue56",
		dynamolock.WithProvisionedThroughput(&types.ProvisionedThroughput{
			ReadCapacityUnits:  aws.Int64(1000),
			WriteCapacityUnits: aws.Int64(1000),
		}),
		dynamolock.WithCustomPartitionKeyName("key"),
	)

	var (
		wg    sync.WaitGroup
		count = 0
	)

	const (
		expectedTimeoutMinimumAge = 15 * time.Second
		expectedCount             = 100
	)

	for range expectedCount {
		wg.Go(func() {
			for {
				lock, errAcquire := lockClient.AcquireLock(
					context.Background(),
					"key",
					dynamolock.WithAdditionalTimeToWaitForLock(expectedTimeoutMinimumAge),
					dynamolock.WithRefreshPeriod(100*time.Millisecond),
				)
				switch errAcquire {
				case nil:
					count++
					_, _ = lockClient.ReleaseLock(context.Background(), lock)
					return
				default:
					var errTimeout *dynamolock.TimeoutError
					if !errors.As(errAcquire, &errTimeout) {
						t.Error("unexpected error:", errAcquire)
						return
					}
					if errTimeout.Age < expectedTimeoutMinimumAge {
						t.Error("timeout happened too fast:", errTimeout.Age)
						return
					}
				}
			}
		})
	}

	wg.Wait()
	if count != expectedCount {
		t.Fatal("did not achieve expected count:", count)
	}
}

func TestReleaseStaleLockKeepsHeartbeatsOfCurrentLock(t *testing.T) {
	t.Parallel()
	c := newClientWithTable(t, dynamodb.NewFromConfig(defaultConfig(t)), "locksStaleRelease",
		dynamolock.WithLeaseDuration(3*time.Second),
		dynamolock.WithHeartbeatPeriod(500*time.Millisecond),
		dynamolock.WithOwnerName("TestReleaseStaleLock"),
	)
	defer func() { _ = c.Close(context.Background()) }()

	stale, err := c.AcquireLock(context.Background(), "stale-release")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.ReleaseLock(context.Background(), stale); err != nil {
		t.Fatal(err)
	}
	current, err := c.AcquireLock(context.Background(), "stale-release")
	if err != nil {
		t.Fatal(err)
	}
	var condFailed *types.ConditionalCheckFailedException
	if ok, err := c.ReleaseLock(context.Background(), stale); ok || !errors.As(err, &condFailed) {
		t.Fatal("releasing the stale lock again: got", ok, err, "want a failed condition")
	}

	time.Sleep(5 * time.Second)
	if current.IsExpired() {
		t.Fatal("heartbeats of the current lock stopped after releasing a stale lock")
	}
}

func TestIsExpiredDoesNotWaitForInFlightHeartbeat(t *testing.T) {
	t.Parallel()
	t.Run("answers mid lease", func(t *testing.T) {
		t.Parallel()
		svc := &interceptedDynamoDBClient{
			DynamoDBClient: dynamodb.NewFromConfig(defaultConfig(t)),
		}
		c := newClientWithTable(t, svc, "locksIsExpiredInFlight",
			dynamolock.WithLeaseDuration(10*time.Second),
			dynamolock.WithOwnerName("TestIsExpiredInFlight"),
			dynamolock.DisableHeartbeat(),
		)
		lock, err := c.AcquireLock(context.Background(), "is-expired-in-flight")
		if err != nil {
			t.Fatal(err)
		}

		inFlight := make(chan struct{})
		proceed := make(chan struct{})
		svc.updateItemPost = func(out *dynamodb.UpdateItemOutput, err error) (*dynamodb.UpdateItemOutput, error) {
			close(inFlight)
			<-proceed
			return out, err
		}
		heartbeatDone := make(chan error, 1)
		go func() { heartbeatDone <- c.SendHeartbeat(context.Background(), lock) }()
		<-inFlight

		answered := make(chan bool, 1)
		go func() { answered <- lock.IsExpired() }()
		select {
		case expired := <-answered:
			if expired {
				t.Error("lock reported as expired in the middle of its lease")
			}
		case <-time.After(2 * time.Second):
			t.Error("IsExpired is blocked behind the in-flight heartbeat")
		}
		close(proceed)
		if err := <-heartbeatDone; err != nil {
			t.Fatal(err)
		}
	})
	t.Run("waits past lease", func(t *testing.T) {
		t.Parallel()
		svc := &interceptedDynamoDBClient{
			DynamoDBClient: dynamodb.NewFromConfig(defaultConfig(t)),
		}
		const leaseDuration = 2 * time.Second
		c := newClientWithTable(t, svc, "locksIsExpiredFinal",
			dynamolock.WithLeaseDuration(leaseDuration),
			dynamolock.WithOwnerName("TestIsExpiredFinal"),
			dynamolock.DisableHeartbeat(),
		)
		acquiredAt := time.Now()
		lock, err := c.AcquireLock(context.Background(), "is-expired-final")
		if err != nil {
			t.Fatal(err)
		}

		inFlight := make(chan struct{})
		proceed := make(chan struct{})
		svc.updateItemPost = func(out *dynamodb.UpdateItemOutput, err error) (*dynamodb.UpdateItemOutput, error) {
			close(inFlight)
			<-proceed
			return out, err
		}
		time.Sleep(leaseDuration * 3 / 4)
		heartbeatDone := make(chan error, 1)
		go func() { heartbeatDone <- c.SendHeartbeat(context.Background(), lock) }()
		<-inFlight
		svc.updateItemPost = nil
		time.Sleep(time.Until(acquiredAt.Add(leaseDuration + leaseDuration/4)))

		answered := make(chan bool, 1)
		go func() { answered <- lock.IsExpired() }()
		select {
		case <-answered:
			t.Fatal("IsExpired answered while a heartbeat that can renew the lease was in flight")
		case <-time.After(200 * time.Millisecond):
		}
		close(proceed)
		if err := <-heartbeatDone; err != nil {
			t.Fatal(err)
		}
		if <-answered {
			t.Fatal("lock reported as expired although the in-flight heartbeat renewed it")
		}
		if err := lock.Close(context.Background()); err != nil {
			t.Fatal("Close did not release the renewed lock:", err)
		}
	})
}

func TestDelayedReleaseKeepsSessionMonitorOfCurrentLock(t *testing.T) {
	t.Parallel()
	svc := &interceptedDynamoDBClient{
		DynamoDBClient: dynamodb.NewFromConfig(defaultConfig(t)),
	}
	c := newClientWithTable(t, svc, "locksDelayedRelease",
		dynamolock.WithLeaseDuration(3*time.Second),
		dynamolock.WithOwnerName("TestDelayedRelease"),
		dynamolock.DisableHeartbeat(),
	)
	previous, err := c.AcquireLock(context.Background(), "delayed-release")
	if err != nil {
		t.Fatal(err)
	}

	landed := make(chan struct{})
	answer := make(chan struct{})
	var once sync.Once
	svc.updateItemPost = func(out *dynamodb.UpdateItemOutput, err error) (*dynamodb.UpdateItemOutput, error) {
		once.Do(func() {
			close(landed)
			<-answer
		})
		return out, err
	}
	released := make(chan error, 1)
	go func() {
		_, err := c.ReleaseLock(context.Background(), previous)
		released <- err
	}()
	<-landed

	dangerZone := make(chan struct{})
	current, err := c.AcquireLock(context.Background(), "delayed-release",
		dynamolock.WithSessionMonitor(500*time.Millisecond, func() { close(dangerZone) }),
	)
	if err != nil {
		t.Fatal(err)
	}
	close(answer)
	if err := <-released; err != nil {
		t.Fatal(err)
	}
	select {
	case <-dangerZone:
	case <-time.After(2 * time.Second):
		t.Fatal("releasing the previous lock stopped the session monitor of the current one")
	}
	if _, err := c.ReleaseLock(context.Background(), current); err != nil {
		t.Fatal(err)
	}
}
