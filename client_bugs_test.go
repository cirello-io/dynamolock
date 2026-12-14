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
	svc := dynamodb.NewFromConfig(defaultConfig(t))
	c, err := dynamolock.New(svc,
		"locksStaleRelease",
		dynamolock.WithLeaseDuration(3*time.Second),
		dynamolock.WithHeartbeatPeriod(500*time.Millisecond),
		dynamolock.WithOwnerName("TestReleaseStaleLock"),
		dynamolock.WithPartitionKeyName("key"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close(context.Background()) }()
	_, _ = c.CreateTable(context.Background(), "locksStaleRelease",
		dynamolock.WithProvisionedThroughput(&types.ProvisionedThroughput{
			ReadCapacityUnits:  aws.Int64(5),
			WriteCapacityUnits: aws.Int64(5),
		}),
		dynamolock.WithCustomPartitionKeyName("key"),
	)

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
