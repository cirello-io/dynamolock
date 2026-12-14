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
	"sync"
	"testing"
	"time"

	dynamolock "cirello.io/dynamolock/v5"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// retriedPutDynamoDBClient simulates an SDK retry of an acquiring PutItem
// whose first attempt landed: the write is applied and the caller gets the
// ConditionalCheckFailedException the retry produces.
type retriedPutDynamoDBClient struct {
	dynamolock.DynamoDBClient
	once sync.Once
}

func (m *retriedPutDynamoDBClient) PutItem(
	ctx context.Context,
	params *dynamodb.PutItemInput,
	optFns ...func(*dynamodb.Options),
) (*dynamodb.PutItemOutput, error) {
	out, err := m.DynamoDBClient.PutItem(ctx, params, optFns...)
	m.once.Do(func() {
		if err == nil {
			out, err = nil, &types.ConditionalCheckFailedException{}
		}
	})
	return out, err
}

func TestAcquireLockRecognizesItsOwnAmbiguousPut(t *testing.T) {
	t.Parallel()
	const table = "acquireLockRecognizesItsOwnAmbiguousPut"
	svc := &retriedPutDynamoDBClient{
		DynamoDBClient: dynamodb.NewFromConfig(defaultConfig(t)),
	}
	c, err := dynamolock.New(svc, table,
		dynamolock.WithLeaseDuration(3*time.Second),
		dynamolock.WithOwnerName("TestAcquireLockRecognizesItsOwnAmbiguousPut"),
		dynamolock.DisableHeartbeat(),
		dynamolock.WithPartitionKeyName("key"),
	)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = c.CreateTable(context.Background(), table,
		dynamolock.WithProvisionedThroughput(&types.ProvisionedThroughput{
			ReadCapacityUnits:  aws.Int64(5),
			WriteCapacityUnits: aws.Int64(5),
		}),
		dynamolock.WithCustomPartitionKeyName("key"),
	)
	start := time.Now()
	lock, err := c.AcquireLock(context.Background(), "k",
		dynamolock.WithData([]byte("payload")),
		dynamolock.WithRefreshPeriod(10*time.Millisecond),
	)
	if err != nil {
		t.Fatal("cannot acquire:", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatal("acquisition waited on its own item for", elapsed)
	}
	if lock.IsExpired() {
		t.Fatal("acquired lock is expired")
	}
	if got := string(lock.Data()); got != "payload" {
		t.Fatal("unexpected lock data:", got)
	}
	if err := c.SendHeartbeat(context.Background(), lock); err != nil {
		t.Fatal("cannot heartbeat the adopted lock:", err)
	}
	if ok, err := c.ReleaseLock(context.Background(), lock); err != nil || !ok {
		t.Fatal("cannot release the adopted lock:", ok, err)
	}
}

// TestAcquireLockDoesNotAdoptItsOwnExpiredPut checks that when the lease of
// the item written by an ambiguous PutItem has run out by the time the client
// reads it back, AcquireLock does not hand back that expired lock.
func TestAcquireLockDoesNotAdoptItsOwnExpiredPut(t *testing.T) {
	t.Parallel()
	const table = "acquireLockDoesNotAdoptItsOwnExpiredPut"
	svc := &retriedPutDynamoDBClient{
		DynamoDBClient: dynamodb.NewFromConfig(defaultConfig(t)),
	}
	c, err := dynamolock.New(svc, table,
		dynamolock.WithLeaseDuration(time.Second),
		dynamolock.WithOwnerName("TestAcquireLockDoesNotAdoptItsOwnExpiredPut"),
		dynamolock.DisableHeartbeat(),
		dynamolock.WithPartitionKeyName("key"),
	)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = c.CreateTable(context.Background(), table,
		dynamolock.WithProvisionedThroughput(&types.ProvisionedThroughput{
			ReadCapacityUnits:  aws.Int64(5),
			WriteCapacityUnits: aws.Int64(5),
		}),
		dynamolock.WithCustomPartitionKeyName("key"),
	)
	lock, err := c.AcquireLock(context.Background(), "k",
		dynamolock.WithRefreshPeriod(1500*time.Millisecond),
		dynamolock.WithAdditionalTimeToWaitForLock(10*time.Second),
	)
	if err != nil {
		t.Fatal("cannot acquire:", err)
	}
	if lock.IsExpired() {
		t.Fatal("AcquireLock returned an expired lock")
	}
	if ok, err := c.ReleaseLock(context.Background(), lock); err != nil || !ok {
		t.Fatal("cannot release the lock:", ok, err)
	}
}
