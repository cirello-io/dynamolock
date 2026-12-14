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

// TestHeartbeatRetryKeepsLeaseStart checks that a heartbeat retry, sent after
// the first attempt landed but its answer was lost, does not push the
// holder's lease start past what a waiting client can observe. The waiter
// first sees the new record version number when the first attempt lands, and
// takes the lock one lease after that; the holder must consider its lease
// expired by then.
func TestHeartbeatRetryKeepsLeaseStart(t *testing.T) {
	t.Parallel()
	const (
		table = "heartbeatRetryKeepsLeaseStart"
		lease = 2 * time.Second
	)
	svc := &interceptedDynamoDBClient{
		DynamoDBClient: dynamodb.NewFromConfig(defaultConfig(t)),
	}
	newClient := func(s dynamolock.DynamoDBClient, owner string) *dynamolock.Client {
		t.Helper()
		c, err := dynamolock.New(s, table,
			dynamolock.WithLeaseDuration(lease),
			dynamolock.WithOwnerName(owner),
			dynamolock.DisableHeartbeat(),
			dynamolock.WithPartitionKeyName("key"),
		)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	a := newClient(svc, "TestHeartbeatRetryKeepsLeaseStart#a")
	b := newClient(dynamodb.NewFromConfig(defaultConfig(t)), "TestHeartbeatRetryKeepsLeaseStart#b")
	_, _ = a.CreateTable(context.Background(), table,
		dynamolock.WithProvisionedThroughput(&types.ProvisionedThroughput{
			ReadCapacityUnits:  aws.Int64(5),
			WriteCapacityUnits: aws.Int64(5),
		}),
		dynamolock.WithCustomPartitionKeyName("key"),
	)
	lockA, err := a.AcquireLock(context.Background(), "k")
	if err != nil {
		t.Fatal(err)
	}

	acquired := make(chan error, 1)
	go func() {
		_, errAcquire := b.AcquireLock(context.Background(), "k",
			dynamolock.WithRefreshPeriod(10*time.Millisecond),
			dynamolock.WithAdditionalTimeToWaitForLock(10*time.Second),
		)
		acquired <- errAcquire
	}()

	time.Sleep(500 * time.Millisecond)
	var failOnce sync.Once
	svc.updateItemPost = func(out *dynamodb.UpdateItemOutput, err error) (*dynamodb.UpdateItemOutput, error) {
		failOnce.Do(func() {
			time.Sleep(time.Second)
			out, err = nil, errors.New("read tcp: connection reset by peer")
		})
		return out, err
	}
	if err := a.SendHeartbeat(context.Background(), lockA,
		dynamolock.HeartbeatRetries(3, 100*time.Millisecond)); err != nil {
		t.Fatal("unexpected heartbeat error:", err)
	}

	if err := <-acquired; err != nil {
		t.Fatal("waiter did not acquire:", err)
	}
	if !lockA.IsExpired() {
		t.Fatal("waiter took the lock while the holder's IsExpired was still false")
	}
}
