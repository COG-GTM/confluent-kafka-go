/**
 * Copyright 2016 Confluent Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package kafka

import (
	"fmt"
	"os"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestConsumerAPIs dry-tests most Consumer APIs, no broker is needed.
func TestConsumerAPIs(t *testing.T) {
	c, err := NewConsumer(&ConfigMap{})
	if err == nil {
		t.Fatalf("Expected NewConsumer() to fail without group.id")
	}

	c, err = NewConsumer(&ConfigMap{
		"group.id":                 "gotest",
		"socket.timeout.ms":        10,
		"session.timeout.ms":       10,
		"enable.auto.offset.store": false, // permit StoreOffsets()
	})
	if err != nil {
		t.Fatalf("%s", err)
	}
	t.Logf("Consumer %s", c)

	testConsumerAPIs(t, c, nil)

	// testing the API's with closed consumer.
	testConsumerAPIs(t, c, getOperationNotAllowedErrorForClosedClient())
}

func testConsumerAPIs(t *testing.T, c *Consumer, errCheck error) {
	err := c.Subscribe("gotest", nil)
	if err != errCheck {
		t.Errorf("Subscribe() should have thrown err : %s, but got %s", errCheck, err)
	}

	err = c.SubscribeTopics([]string{"gotest1", "gotest2"},
		func(my_c *Consumer, ev Event) error {
			t.Logf("%s", ev)
			return nil
		})
	if err != errCheck {
		t.Errorf("SubscribeTopics() should have thrown err : %s, but got %s", errCheck, err)
	}

	_, err = c.Commit()
	if err != errCheck && err.(Error).Code() != ErrNoOffset {
		t.Errorf("Commit() should have thrown err : %s, but got %s", errCheck, err)
	}

	err = c.Unsubscribe()
	if err != errCheck {
		t.Errorf("Unsubscribe() should have thrown err : %s, but got %s", errCheck, err)
	}

	topic := "gotest"
	stored, err := c.StoreOffsets([]TopicPartition{{Topic: &topic, Partition: 0, Offset: 1}})
	if err != errCheck && err.(Error).Code() != ErrUnknownPartition {
		t.Errorf("StoreOffsets() failed: %s", err)
		toppar := stored[0]
		if toppar.Error != nil && toppar.Error.(Error).Code() == ErrUnknownPartition {
			t.Errorf("StoreOffsets() TopicPartition error: %s", toppar.Error)
		}
	}
	var empty []TopicPartition
	stored, err = c.StoreOffsets(empty)
	if err != errCheck {
		t.Errorf("StoreOffsets() should have thrown err : %s, but got %s", errCheck, err)
	}

	// test StoreMessage doesn't fail either
	stored, err = c.StoreMessage(&Message{TopicPartition: TopicPartition{Topic: &topic, Partition: 0, Offset: 1}})
	if err != errCheck && err.(Error).Code() != ErrUnknownPartition {
		t.Errorf("StoreMessage() failed: %s", err)
		toppar := stored[0]
		if toppar.Error != nil && toppar.Error.(Error).Code() == ErrUnknownPartition {
			t.Errorf("StoreMessage() TopicPartition error: %s", toppar.Error)
		}
	}

	topic1 := "gotest1"
	topic2 := "gotest2"
	err = c.Assign([]TopicPartition{{Topic: &topic1, Partition: 2},
		{Topic: &topic2, Partition: 1}})
	if err != errCheck {
		t.Errorf("Assign() should have thrown err : %s, but got %s", errCheck, err)
	}

	err = c.Seek(TopicPartition{Topic: &topic1, Partition: 2, Offset: -1}, 1)
	if err != errCheck {
		t.Errorf("Seek() should have thrown err : %s, but got %s", errCheck, err)
	}

	// SeekPartitions
	seekedPartitions, err := c.SeekPartitions([]TopicPartition{})
	if !c.IsClosed() && err == nil {
		t.Errorf("SeekPartitions(empty) succeeded when it should fail")
	}

	seekedPartitions, err = c.SeekPartitions([]TopicPartition{
		{Topic: &topic, Partition: 0, Offset: -1},
		{Topic: &topic, Partition: 1, Offset: 1},
	})
	if err != errCheck {
		t.Errorf("SeekPartitions() should have thrown err : %s, but got %s", errCheck, err)
	}

	if !c.IsClosed() && len(seekedPartitions) != 2 {
		t.Errorf("SeekedPartitions() seekedPartitions length %d should be 2",
			len(seekedPartitions))
	}

	// Pause & Resume
	err = c.Pause([]TopicPartition{{Topic: &topic1, Partition: 2},
		{Topic: &topic2, Partition: 1}})
	if err != errCheck {
		t.Errorf("Pause() should have thrown err : %s, but got %s", errCheck, err)
	}
	err = c.Resume([]TopicPartition{{Topic: &topic1, Partition: 2},
		{Topic: &topic2, Partition: 1}})
	if err != errCheck {
		t.Errorf("Resume() should have thrown err : %s, but got %s", errCheck, err)
	}

	err = c.Unassign()
	if err != errCheck {
		t.Errorf("Unassign() should have thrown err : %s, but got %s", errCheck, err)
	}

	// Incremental Assign & Unassign
	err = c.IncrementalAssign([]TopicPartition{
		{Topic: &topic1, Partition: 9, Offset: 1},
		{Topic: &topic2, Partition: 40, Offset: OffsetEnd},
		{Topic: &topic1, Partition: 10, Offset: OffsetInvalid},
		{Topic: &topic2, Partition: 30},
	})
	if err != errCheck {
		t.Errorf("IncrementalAssign() should have thrown err : %s, but got %s", errCheck, err)
	}

	err = c.IncrementalUnassign([]TopicPartition{
		{Topic: &topic2, Partition: 30},
		{Topic: &topic2, Partition: 40},
		{Topic: &topic1, Partition: 10},
	})
	if err != errCheck {
		t.Errorf("IncrementalUnassign() should have thrown err : %s, but got %s", errCheck, err)
	}

	assignment, err := c.Assignment()
	if err != errCheck {
		t.Errorf("Assignment() should have thrown err : %s, but got %s", errCheck, err)
	}

	t.Logf("(Incremental) Assignment: %s\n", assignment)
	if !c.IsClosed() && (len(assignment) != 1 ||
		*assignment[0].Topic != topic1 ||
		assignment[0].Partition != 9) {
		t.Errorf("(Incremental) Assignment mismatch: %v", assignment)
	}

	// ConsumerGroupMetadata
	_, err = c.GetConsumerGroupMetadata()
	if err != errCheck {
		t.Errorf("GetConsumerGroupMetadata() should have thrown err : %s, but got %s", errCheck, err)
	}

	_, err = NewTestConsumerGroupMetadata("mygroup")
	if err != nil {
		t.Errorf("Expected valid ConsumerGroupMetadata: %v", err)
	}

	topic = "mytopic"
	// OffsetsForTimes
	offsets, err := c.OffsetsForTimes([]TopicPartition{{Topic: &topic, Offset: 12345}}, 100)
	t.Logf("OffsetsForTimes() returned Offsets %s and error %s\n", offsets, err)
	if !c.IsClosed() && err == nil {
		t.Errorf("OffsetsForTimes() should have failed\n")
	} else if c.IsClosed() && err != errCheck {
		t.Errorf("OffsetsForTimes() should have thrown %v but threw %v", errCheck, err)
	}
	if !c.IsClosed() && offsets != nil {
		t.Errorf("OffsetsForTimes() failed but returned non-nil Offsets: %s\n", offsets)
	}

	// Position
	offsets, err = c.Position([]TopicPartition{
		{Topic: &topic, Partition: 10},
		{Topic: &topic, Partition: 5},
	})
	t.Logf("Position() returned Offsets %s and error %v\n", offsets, err)
	if err != errCheck {
		t.Errorf("Position() should have thrown %v but threw %v", errCheck, err)
	}
	if !c.IsClosed() && offsets == nil {
		t.Errorf("Position() should not have returned nil\n")
	}

	// Committed
	offsets, err = c.Committed([]TopicPartition{{Topic: &topic, Partition: 5}}, 10)
	t.Logf("Committed() returned Offsets %s and error %s\n", offsets, err)
	if !c.IsClosed() && err == nil {
		t.Errorf("Committed() should have failed\n")
	} else if c.IsClosed() && err != errCheck {
		t.Errorf("Committed() should have thrown %v but threw %v", errCheck, err)
	}
	if !c.IsClosed() && offsets != nil {
		t.Errorf("Committed() failed but returned non-nil Offsets: %s\n", offsets)
	}

	if !c.IsClosed() {
		msg, err := c.ReadMessage(time.Millisecond)
		t.Logf("ReadMessage() returned message %s and error %s\n", msg, err)

		// Check both ErrTimedOut and IsTimeout() to ensure they're consistent.
		if err == nil || !err.(Error).IsTimeout() {
			t.Errorf("ReadMessage() should time out, instead got %s\n", err)
		}
		if err == nil || err.(Error).Code() != ErrTimedOut {
			t.Errorf("ReadMessage() should time out, instead got %s\n", err)
		}
		if msg != nil {
			t.Errorf("ReadMessage() should not return a message in case of error\n")
		}
	}

	// Tests the SetSaslCredentials call to ensure that the API does not crash.
	err = c.SetSaslCredentials("username", "password")
	if err != errCheck {
		t.Errorf("SetSaslCredentials() should have thrown %v but threw %v", errCheck, err)
	}

	err = c.Close()
	if err != errCheck {
		t.Errorf("Close() should have thrown %v but threw %v", errCheck, err)
	}
}

func TestConsumerSubscription(t *testing.T) {
	c, err := NewConsumer(&ConfigMap{"group.id": "gotest"})
	if err != nil {
		t.Fatalf("%s", err)
	}

	topics := []string{"gotest1", "gotest2", "gotest3"}
	sort.Strings(topics)

	err = c.SubscribeTopics(topics, nil)
	if err != nil {
		t.Fatalf("SubscribeTopics failed: %s", err)
	}

	subscription, err := c.Subscription()
	if err != nil {
		t.Fatalf("Subscription() failed: %s", err)
	}

	sort.Strings(subscription)

	t.Logf("Compare Subscription %v to original list of topics %v\n",
		subscription, topics)

	r := reflect.DeepEqual(topics, subscription)
	if r != true {
		t.Fatalf("Subscription() %v does not match original topics %v",
			subscription, topics)
	}
	c.Close()
}

func TestConsumerAssignment(t *testing.T) {
	c, err := NewConsumer(&ConfigMap{"group.id": "gotest"})
	if err != nil {
		t.Fatalf("%s", err)
	}
	testConsumerAssignment(t, c, nil)
	// testConsumerAssignment on closed Consumer
	testConsumerAssignment(t, c, getOperationNotAllowedErrorForClosedClient())
}

func testConsumerAssignment(t *testing.T, c *Consumer, errCheck error) {
	topic0 := "topic0"
	topic1 := "topic1"
	partitions := TopicPartitions{
		{Topic: &topic1, Partition: 1},
		{Topic: &topic1, Partition: 3},
		{Topic: &topic0, Partition: 2}}
	sort.Sort(partitions)

	err := c.Assign(partitions)
	if err != errCheck {
		t.Fatalf("Assign() should have thrown %v but threw %v", errCheck, err)
	}

	assignment, err := c.Assignment()
	if err != errCheck {
		t.Fatalf("Assignment() should have thrown %v but threw %v", errCheck, err)
	}

	sort.Sort(TopicPartitions(assignment))

	t.Logf("Compare Assignment %v to original list of partitions %v\n",
		assignment, partitions)

	// Use Logf instead of Errorf for timeout-checking errors on CI builds
	// since CI environments are unreliable timing-wise.
	tmoutFunc := t.Errorf
	_, onCi := os.LookupEnv("CI")
	if onCi {
		tmoutFunc = t.Logf
	}

	// Test ReadMessage()
	for _, tmout := range []time.Duration{0, 200 * time.Millisecond} {
		start := time.Now()
		m, err := c.ReadMessage(tmout)
		duration := time.Since(start)

		t.Logf("ReadMessage(%v) ret %v and %v in %v", tmout, m, err, duration)
		if c.IsClosed() && err != errCheck {
			t.Errorf("Expected ReadMessage to fail with error %v, but failed with %v", errCheck, err)
		} else if !c.IsClosed() && (m != nil || err == nil) {
			t.Errorf("Expected ReadMessage to fail: %v, %v", m, err)
		}
		if !c.IsClosed() && err.(Error).Code() != ErrTimedOut {
			t.Errorf("Expected ReadMessage to fail with ErrTimedOut, not %v", err)
		}

		if !c.IsClosed() && tmout == 0 {
			if duration.Seconds() > 0.1 {
				tmoutFunc("Expected ReadMessage(%v) to fail after max 100ms, not %v", tmout, duration)
			}
		} else if !c.IsClosed() && tmout > 0 {
			if duration.Seconds() < tmout.Seconds()*0.75 || duration.Seconds() > tmout.Seconds()*1.25 {
				tmoutFunc("Expected ReadMessage() to fail after %v -+25%%, not %v", tmout, duration)
			}
		}
	}

	// reflect.DeepEqual() can't be used since TopicPartition.Topic
	// is a pointer to a string rather than a string and the pointer
	// will differ between partitions and assignment.
	// Instead do a simple stringification + string compare.
	if !c.IsClosed() && (fmt.Sprintf("%v", assignment) != fmt.Sprintf("%v", partitions)) {
		t.Fatalf("Assignment() %v does not match original partitions %v",
			assignment, partitions)
	}
	err = c.Close()
	if err != errCheck {
		t.Errorf("Assignment() should have thrown %v but threw %v", errCheck, err)
	}
}

func TestConsumerOAuthBearerConfig(t *testing.T) {
	myOAuthConfig := "scope=myscope principal=gotest"

	c, err := NewConsumer(&ConfigMap{
		"group.id":                 "test",
		"security.protocol":        "SASL_PLAINTEXT",
		"go.events.channel.enable": true,
		"sasl.mechanisms":          "OAUTHBEARER",
		"sasl.oauthbearer.config":  myOAuthConfig,
	})
	if err != nil {
		t.Fatalf("NewConsumer failed: %s", err)
	}

	// Wait for initial OAuthBearerTokenRefresh and check
	// that its SerializerConfig string is identical to myOAuthConfig
	for {
		ev := <-c.Events()
		oatr, ok := ev.(OAuthBearerTokenRefresh)
		if !ok {
			continue
		}

		t.Logf("Got %s with SerializerConfig \"%s\"", oatr, oatr.Config)

		if oatr.Config != myOAuthConfig {
			t.Fatalf("%s: Expected .SerializerConfig to be %s, not %s",
				oatr, myOAuthConfig, oatr.Config)
		}

		// Verify that we can set a token
		err = c.SetOAuthBearerToken(OAuthBearerToken{
			TokenValue: "aaaa",
			Expiration: time.Now().Add(time.Second * time.Duration(60)),
			Principal:  "gotest",
		})
		if err != nil {
			t.Fatalf("Failed to set token: %s", err)
		}

		// Verify that we can set a token refresh failure
		err = c.SetOAuthBearerTokenFailure("A token failure test")
		if err != nil {
			t.Fatalf("Failed to set token failure: %s", err)
		}

		break
	}

	c.Close()
}

func TestConsumerLog(t *testing.T) {
	logsChan := make(chan LogEvent, 1000)

	c, err := NewConsumer(&ConfigMap{
		"debug":                  "all",
		"go.logs.channel.enable": true,
		"go.logs.channel":        logsChan,
		"group.id":               "gotest"})
	if err != nil {
		t.Fatalf("%s", err)
	}

	if c.Logs() != logsChan {
		t.Fatalf("Expected c.Logs() %v == logsChan %v", c.Logs(), logsChan)
	}

	expectedLogs := map[struct {
		tag     string
		message string
	}]bool{
		{"MEMBERID", "gotest"}:  false,
		{"CGRPSTATE", "gotest"}: false,
		{"CGRPQUERY", "gotest"}: false,
	}

	go func() {
		for {
			select {
			case log, ok := <-logsChan:
				if !ok {
					return
				}

				for expectedLog, found := range expectedLogs {
					if found {
						continue
					}
					if log.Tag != expectedLog.tag {
						continue
					}
					if strings.Contains(log.Message, expectedLog.message) {
						expectedLogs[expectedLog] = true
					}
				}
			}
		}
	}()

	<-time.After(time.Second * 3)

	if err := c.Close(); err != nil {
		t.Fatal("Failed to close consumer.")
	}

	for expectedLog, found := range expectedLogs {
		if !found {
			t.Errorf(
				"Expected to find log with tag `%s' and message containing `%s',"+
					" but didn't find any.",
				expectedLog.tag,
				expectedLog.message)
		}
	}
}

func wrapRebalanceCb(assignedEvents *int32, revokedEvents *int32, t *testing.T) func(c *Consumer, event Event) error {
	return func(c *Consumer, event Event) error {
		switch ev := event.(type) {
		case AssignedPartitions:
			atomic.AddInt32(assignedEvents, 1)

			t.Logf("%v, %s rebalance: %d new partition(s) assigned: %v\n",
				c, c.GetRebalanceProtocol(), len(ev.Partitions),
				ev.Partitions)
			err := c.Assign(ev.Partitions)
			if err != nil {
				panic(err)
			}

		case RevokedPartitions:
			atomic.AddInt32(revokedEvents, 1)

			t.Logf("%v, %s rebalance: %d partition(s) revoked: %v\n",
				c, c.GetRebalanceProtocol(), len(ev.Partitions),
				ev.Partitions)
			if c.AssignmentLost() {
				// Our consumer has been kicked out of the group and the
				// entire assignment is thus lost.
				t.Logf("%v, Current assignment lost!\n", c)
			}

			// The client automatically calls Unassign() unless
			// the callback has already called that method.
		}
		return nil
	}
}

func testPoll(c *Consumer, doneChan chan bool, t *testing.T, wg *sync.WaitGroup) {
	defer wg.Done()

	run := true
	for run {
		select {
		case <-doneChan:
			run = false

		default:
			ev := c.Poll(100)
			if ev == nil {
				continue
			}
			switch e := ev.(type) {
			case *Message:
				t.Logf("Message on %s:\n%s\n",
					e.TopicPartition, string(e.Value))
				if e.Headers != nil {
					t.Logf("Headers: %v\n", e.Headers)
				}

			case Error:
				// Errors should generally be
				// considered informational, the client
				// will try to automatically recover.
				t.Logf("Error: %v: %v for "+
					"consumer %v\n", e.Code(), e, c)

			default:
				t.Logf("Ignored %v for consumer %v\n",
					e, c)
			}
		}
	}
}

// TestConsumerCloseForStaticMember verifies the rebalance
// for static membership.
// According to KIP-345, the consumer group will not trigger rebalance unless
//  1. A new member joins
//  2. A leader rejoins (possibly due to topic assignment change)
//  3. An existing member offline time is over session timeout
//  4. Broker receives a leave group request containing alistof
//     `group.instance.id`s (details later)
//
// This test uses 3 consumers while each consumer joins after the assignment
// finished for the previous consumers.
// The expected behavior for these consumers are:
//  1. First consumer joins, AssignedPartitions happens. Assign all the
//     partitions to it.
//  2. Second consumer joins, RevokedPartitions happens from the first consumer,
//     then AssignedPartitions happens to both consumers.
//  3. Third consumer joins, RevokedPartitions happens from the previous two
//     consumers, then AssignedPartitions happens to all the three consumers.
//  4. Close the second consumer, revoke its assignments will happen, but it
//     should not notice other consumers.
//  5. Rejoin the second consumer, rebalance should not happen to all the other
//     consumers since it's not the leader, AssignedPartitions only happened
//     to this consumer to assign the partitions.
//  6. Close the third consumer, revoke its assignments will happen, but it
//     should not notice other consumers.
//  7. Close the rejoined consumer, revoke its assignments will happen,
//     but it should not notice other consumers.
//  8. Close the first consumer, revoke its assignments will happen.
//
// The total number of AssignedPartitions for the first consumer is 3,
// and the total number of RevokedPartitions for the first consumer is 3.
// The total number of AssignedPartitions for the second consumer is 2,
// and the total number of RevokedPartitions for the second consumer is 2.
// The total number of AssignedPartitions for the third consumer is 1,
// and the total number of RevokedPartitions for the third consumer is 1.
// The total number of AssignedPartitions for the rejoined consumer
// (originally second consumer) is 1,
// and the total number of RevokedPartitions for the rejoined consumer
// (originally second consumer) is 1.
func TestConsumerCloseForStaticMember(t *testing.T) {
	if !testconfRead() {
		t.Skipf("Missing testconf.json")
	}
	broker := testconf.Brokers
	topic := createTestTopic(t, "staticMembership", 3, 1)

	var assignedEvents1 int32
	var revokedEvents1 int32

	var assignedEvents2 int32
	var revokedEvents2 int32

	var assignedEvents3 int32
	var revokedEvents3 int32

	var assignedEvents4 int32
	var revokedEvents4 int32

	conf1 := ConfigMap{
		"bootstrap.servers":    broker,
		"group.id":             "rebalance",
		"session.timeout.ms":   "6000",
		"max.poll.interval.ms": "10000",
		"group.instance.id":    "staticmember1",
	}
	c1, err := NewConsumer(&conf1)

	conf2 := ConfigMap{
		"bootstrap.servers":    broker,
		"group.id":             "rebalance",
		"session.timeout.ms":   "6000",
		"max.poll.interval.ms": "10000",
		"group.instance.id":    "staticmember2",
	}
	c2, err := NewConsumer(&conf2)
	if err != nil {
		t.Fatalf("%s", err)
	}

	conf3 := ConfigMap{
		"bootstrap.servers":    broker,
		"group.id":             "rebalance",
		"session.timeout.ms":   "6000",
		"max.poll.interval.ms": "10000",
		"group.instance.id":    "staticmember3",
	}

	c3, err := NewConsumer(&conf3)
	if err != nil {
		t.Fatalf("%s", err)
	}
	wrapRebalancecb1 := wrapRebalanceCb(&assignedEvents1, &revokedEvents1, t)
	err = c1.Subscribe(topic, wrapRebalancecb1)
	if err != nil {
		t.Fatalf("Failed to subscribe to topic %s: %s\n", topic, err)
	}

	wg := sync.WaitGroup{}
	doneChan := make(chan bool, 3)

	wg.Add(1)
	go testPoll(c1, doneChan, t, &wg)
	testConsumerWaitAssignment(c1, t)

	closeChan := make(chan bool)
	wrapRebalancecb2 := wrapRebalanceCb(&assignedEvents2, &revokedEvents2, t)
	err = c2.Subscribe(topic, wrapRebalancecb2)
	if err != nil {
		t.Fatalf("Failed to subscribe to topic %s: %s\n", topic, err)
	}
	wg.Add(1)
	go testPoll(c2, closeChan, t, &wg)
	testConsumerWaitAssignment(c2, t)

	wrapRebalancecb3 := wrapRebalanceCb(&assignedEvents3, &revokedEvents3, t)
	err = c3.Subscribe(topic, wrapRebalancecb3)
	if err != nil {
		t.Fatalf("Failed to subscribe to topic %s: %s\n", topic, err)
	}
	wg.Add(1)
	go testPoll(c3, doneChan, t, &wg)
	testConsumerWaitAssignment(c3, t)

	closeChan <- true
	close(closeChan)
	c2.Close()

	c2, err = NewConsumer(&conf2)
	if err != nil {
		t.Fatalf("%s", err)
	}

	wrapRebalancecb4 := wrapRebalanceCb(&assignedEvents4, &revokedEvents4, t)
	err = c2.Subscribe(topic, wrapRebalancecb4)
	if err != nil {
		t.Fatalf("Failed to subscribe to topic %s: %s\n", topic, err)
	}

	wg.Add(1)
	go testPoll(c2, doneChan, t, &wg)
	testConsumerWaitAssignment(c2, t)

	doneChan <- true
	close(doneChan)

	c3.Close()
	c2.Close()
	c1.Close()

	wg.Wait()

	// Wait 2 * session.timeout.ms to make sure no revokedEvents happens
	time.Sleep(2 * 6000 * time.Millisecond)

	if atomic.LoadInt32(&assignedEvents1) != 3 {
		t.Fatalf("3 assignedEvents are Expected to happen for the first consumer, but %d happened\n",
			atomic.LoadInt32(&assignedEvents1))
	}

	if atomic.LoadInt32(&revokedEvents1) != 3 {
		t.Fatalf("3 revokedEvents are Expected to happen for the first consumer, but %d happened\n",
			atomic.LoadInt32(&revokedEvents1))
	}

	if atomic.LoadInt32(&assignedEvents2) != 2 {
		t.Fatalf("2 assignedEvents are Expected to happen for the second consumer, but %d happened\n",
			atomic.LoadInt32(&assignedEvents2))
	}
	if atomic.LoadInt32(&revokedEvents2) != 2 {
		t.Fatalf("2 revokedEvents is Expected to happen for the second consumer, but %d happened\n",
			atomic.LoadInt32(&revokedEvents2))
	}

	if atomic.LoadInt32(&assignedEvents3) != 1 {
		t.Fatalf("1 assignedEvents is Expected to happen for the third consumer, but %d happened\n",
			atomic.LoadInt32(&assignedEvents3))
	}
	if atomic.LoadInt32(&revokedEvents3) != 1 {
		t.Fatalf("1 revokedEvents is Expected to happen for the third consumer, but %d happened\n",
			atomic.LoadInt32(&revokedEvents3))
	}

	if atomic.LoadInt32(&assignedEvents4) != 1 {
		t.Fatalf("1 assignedEvents is Expected to happen for the rejoined consumer(originally second consumer), but %d happened\n",
			atomic.LoadInt32(&assignedEvents4))
	}
	if atomic.LoadInt32(&revokedEvents4) != 1 {
		t.Fatalf("1 revokedEvents is Expected to happen for the rejoined consumer(originally second consumer), but %d happened\n",
			atomic.LoadInt32(&revokedEvents4))
	}
}

func testConsumerWaitAssignment(c *Consumer, t *testing.T) {
	run := true
	for run {
		assignment, err := c.Assignment()
		if err != nil {
			t.Fatalf("Assignment failed: %s\n", err)
		}

		if len(assignment) != 0 {
			t.Logf("%v Assigned partitions are: %v\n", c, assignment)
			run = false
		}
	}
}

// TestConsumerErrorCodes tests that various error codes are properly defined
// and can be used for error checking in consumer operations.
func TestConsumerErrorCodes(t *testing.T) {
	testCases := []struct {
		name     string
		code     ErrorCode
		expected string
	}{
		{"ErrKeyDeserialization", ErrKeyDeserialization, "Local: Key deserialization error"},
		{"ErrValueDeserialization", ErrValueDeserialization, "Local: Value deserialization error"},
		{"ErrNoOffset", ErrNoOffset, "Local: No offset stored"},
		{"ErrOffsetOutOfRange", ErrOffsetOutOfRange, "Broker: Offset out of range"},
		{"ErrRebalanceInProgress", ErrRebalanceInProgress, "Broker: Group rebalance in progress"},
		{"ErrAssignmentLost", ErrAssignmentLost, "Local: Group partition assignment lost"},
		{"ErrAuthentication", ErrAuthentication, "Local: Authentication failure"},
		{"ErrGroupAuthorizationFailed", ErrGroupAuthorizationFailed, "Broker: Group authorization failed"},
		{"ErrUnknownTopic", ErrUnknownTopic, "Local: Unknown topic"},
		{"ErrUnknownPartition", ErrUnknownPartition, "Local: Unknown partition"},
		{"ErrMaxPollExceeded", ErrMaxPollExceeded, "Local: Maximum application poll interval (max.poll.interval.ms) exceeded"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.code.String() != tc.expected {
				t.Errorf("Expected %s.String() to be %q, got %q",
					tc.name, tc.expected, tc.code.String())
			}
		})
	}
}

// TestConsumerDeserializationErrors tests error handling for deserialization errors.
func TestConsumerDeserializationErrors(t *testing.T) {
	c, err := NewConsumer(&ConfigMap{
		"group.id":          "test-deserialization-errors",
		"socket.timeout.ms": 10,
		"session.timeout.ms": 10,
	})
	if err != nil {
		t.Fatalf("Failed to create consumer: %s", err)
	}
	defer c.Close()

	topic := "test-topic"

	t.Run("KeyDeserializationError", func(t *testing.T) {
		err := NewError(ErrKeyDeserialization, "failed to deserialize key", false)
		if err.Code() != ErrKeyDeserialization {
			t.Errorf("Expected error code %v, got %v", ErrKeyDeserialization, err.Code())
		}
		if err.IsFatal() {
			t.Error("Key deserialization error should not be fatal")
		}

		msg := &Message{
			TopicPartition: TopicPartition{
				Topic:     &topic,
				Partition: 0,
				Offset:    100,
				Error:     err,
			},
			Key:   []byte("invalid-key"),
			Value: []byte("test-value"),
		}

		if msg.TopicPartition.Error == nil {
			t.Error("Expected message to have deserialization error")
		}
		if msg.TopicPartition.Error.(Error).Code() != ErrKeyDeserialization {
			t.Errorf("Expected ErrKeyDeserialization, got %v",
				msg.TopicPartition.Error.(Error).Code())
		}
	})

	t.Run("ValueDeserializationError", func(t *testing.T) {
		err := NewError(ErrValueDeserialization, "failed to deserialize value", false)
		if err.Code() != ErrValueDeserialization {
			t.Errorf("Expected error code %v, got %v", ErrValueDeserialization, err.Code())
		}
		if err.IsFatal() {
			t.Error("Value deserialization error should not be fatal")
		}

		msg := &Message{
			TopicPartition: TopicPartition{
				Topic:     &topic,
				Partition: 0,
				Offset:    100,
				Error:     err,
			},
			Key:   []byte("test-key"),
			Value: []byte("invalid-value"),
		}

		if msg.TopicPartition.Error == nil {
			t.Error("Expected message to have deserialization error")
		}
		if msg.TopicPartition.Error.(Error).Code() != ErrValueDeserialization {
			t.Errorf("Expected ErrValueDeserialization, got %v",
				msg.TopicPartition.Error.(Error).Code())
		}
	})
}

// TestConsumerOffsetErrors tests error handling for offset-related errors.
func TestConsumerOffsetErrors(t *testing.T) {
	c, err := NewConsumer(&ConfigMap{
		"group.id":                 "test-offset-errors",
		"socket.timeout.ms":        10,
		"session.timeout.ms":       10,
		"enable.auto.offset.store": false,
	})
	if err != nil {
		t.Fatalf("Failed to create consumer: %s", err)
	}
	defer c.Close()

	topic := "test-topic"

	t.Run("NoOffsetError", func(t *testing.T) {
		err := NewError(ErrNoOffset, "no offset stored", false)
		if err.Code() != ErrNoOffset {
			t.Errorf("Expected error code %v, got %v", ErrNoOffset, err.Code())
		}

		_, commitErr := c.Commit()
		if commitErr != nil {
			kafkaErr, ok := commitErr.(Error)
			if ok && kafkaErr.Code() == ErrNoOffset {
				t.Logf("Got expected ErrNoOffset on commit without assignment: %v", kafkaErr)
			}
		}
	})

	t.Run("OffsetOutOfRangeError", func(t *testing.T) {
		err := NewError(ErrOffsetOutOfRange, "offset out of range", false)
		if err.Code() != ErrOffsetOutOfRange {
			t.Errorf("Expected error code %v, got %v", ErrOffsetOutOfRange, err.Code())
		}

		tp := TopicPartition{
			Topic:     &topic,
			Partition: 0,
			Offset:    999999999,
			Error:     err,
		}

		if tp.Error == nil {
			t.Error("Expected TopicPartition to have error")
		}
		if tp.Error.(Error).Code() != ErrOffsetOutOfRange {
			t.Errorf("Expected ErrOffsetOutOfRange, got %v", tp.Error.(Error).Code())
		}
	})

	t.Run("StoreOffsetsWithInvalidPartition", func(t *testing.T) {
		_, err := c.StoreOffsets([]TopicPartition{
			{Topic: &topic, Partition: 999, Offset: 100},
		})
		if err != nil {
			kafkaErr, ok := err.(Error)
			if ok {
				t.Logf("StoreOffsets with invalid partition returned: %v (code: %v)",
					kafkaErr, kafkaErr.Code())
			}
		}
	})
}

// TestConsumerRebalanceErrors tests error handling for rebalance-related errors.
func TestConsumerRebalanceErrors(t *testing.T) {
	c, err := NewConsumer(&ConfigMap{
		"group.id":                        "test-rebalance-errors",
		"socket.timeout.ms":               10,
		"session.timeout.ms":              10,
		"go.application.rebalance.enable": true,
	})
	if err != nil {
		t.Fatalf("Failed to create consumer: %s", err)
	}
	defer c.Close()

	t.Run("RebalanceInProgressError", func(t *testing.T) {
		err := NewError(ErrRebalanceInProgress, "group rebalance in progress", false)
		if err.Code() != ErrRebalanceInProgress {
			t.Errorf("Expected error code %v, got %v", ErrRebalanceInProgress, err.Code())
		}
		if err.IsFatal() {
			t.Error("Rebalance in progress error should not be fatal")
		}
		t.Logf("RebalanceInProgress error string: %s", err.String())
	})

	t.Run("AssignmentLostError", func(t *testing.T) {
		err := NewError(ErrAssignmentLost, "partition assignment lost", false)
		if err.Code() != ErrAssignmentLost {
			t.Errorf("Expected error code %v, got %v", ErrAssignmentLost, err.Code())
		}
		if err.IsFatal() {
			t.Error("Assignment lost error should not be fatal")
		}
		t.Logf("AssignmentLost error string: %s", err.String())

		lost := c.AssignmentLost()
		t.Logf("AssignmentLost() returned: %v (expected false without active rebalance)", lost)
	})

	t.Run("RebalanceCallbackWithError", func(t *testing.T) {
		var rebalanceErr error
		rebalanceCb := func(consumer *Consumer, ev Event) error {
			switch e := ev.(type) {
			case AssignedPartitions:
				t.Logf("AssignedPartitions event: %v", e.Partitions)
				return consumer.Assign(e.Partitions)
			case RevokedPartitions:
				t.Logf("RevokedPartitions event: %v", e.Partitions)
				if consumer.AssignmentLost() {
					rebalanceErr = NewError(ErrAssignmentLost, "assignment lost during revoke", false)
				}
				return nil
			}
			return nil
		}

		err := c.Subscribe("test-rebalance-topic", rebalanceCb)
		if err != nil {
			t.Logf("Subscribe returned: %v", err)
		}

		if rebalanceErr != nil {
			t.Logf("Rebalance callback captured error: %v", rebalanceErr)
		}
	})
}

// TestConsumerAuthenticationErrors tests error handling for authentication failures.
func TestConsumerAuthenticationErrors(t *testing.T) {
	t.Run("AuthenticationError", func(t *testing.T) {
		err := NewError(ErrAuthentication, "authentication failed", false)
		if err.Code() != ErrAuthentication {
			t.Errorf("Expected error code %v, got %v", ErrAuthentication, err.Code())
		}
		if err.IsFatal() {
			t.Error("Authentication error should not be fatal by default")
		}
		t.Logf("Authentication error string: %s", err.String())
	})

	t.Run("FatalAuthenticationError", func(t *testing.T) {
		err := NewError(ErrAuthentication, "fatal authentication failure", true)
		if err.Code() != ErrAuthentication {
			t.Errorf("Expected error code %v, got %v", ErrAuthentication, err.Code())
		}
		if !err.IsFatal() {
			t.Error("Fatal authentication error should be marked as fatal")
		}
		if !strings.Contains(err.String(), "Fatal error") {
			t.Errorf("Fatal error string should contain 'Fatal error', got: %s", err.String())
		}
	})

	t.Run("GroupAuthorizationFailedError", func(t *testing.T) {
		err := NewError(ErrGroupAuthorizationFailed, "group authorization failed", false)
		if err.Code() != ErrGroupAuthorizationFailed {
			t.Errorf("Expected error code %v, got %v", ErrGroupAuthorizationFailed, err.Code())
		}
		t.Logf("GroupAuthorizationFailed error string: %s", err.String())
	})

	t.Run("ConsumerWithInvalidSASL", func(t *testing.T) {
		_, err := NewConsumer(&ConfigMap{
			"group.id":           "test-auth-errors",
			"bootstrap.servers":  "localhost:9092",
			"security.protocol":  "SASL_PLAINTEXT",
			"sasl.mechanisms":    "PLAIN",
			"sasl.username":      "invalid-user",
			"sasl.password":      "invalid-password",
			"socket.timeout.ms":  10,
			"session.timeout.ms": 10,
		})
		if err != nil {
			t.Logf("Consumer creation with invalid SASL config: %v", err)
		} else {
			t.Log("Consumer created successfully (auth errors occur at connection time)")
		}
	})
}

// TestConsumerUnknownTopicPartitionErrors tests error handling for unknown topic/partition errors.
func TestConsumerUnknownTopicPartitionErrors(t *testing.T) {
	c, err := NewConsumer(&ConfigMap{
		"group.id":          "test-unknown-errors",
		"socket.timeout.ms": 10,
		"session.timeout.ms": 10,
	})
	if err != nil {
		t.Fatalf("Failed to create consumer: %s", err)
	}
	defer c.Close()

	t.Run("UnknownTopicError", func(t *testing.T) {
		err := NewError(ErrUnknownTopic, "unknown topic", false)
		if err.Code() != ErrUnknownTopic {
			t.Errorf("Expected error code %v, got %v", ErrUnknownTopic, err.Code())
		}
		t.Logf("UnknownTopic error string: %s", err.String())
	})

	t.Run("UnknownPartitionError", func(t *testing.T) {
		err := NewError(ErrUnknownPartition, "unknown partition", false)
		if err.Code() != ErrUnknownPartition {
			t.Errorf("Expected error code %v, got %v", ErrUnknownPartition, err.Code())
		}
		t.Logf("UnknownPartition error string: %s", err.String())
	})

	t.Run("StoreOffsetsUnknownPartition", func(t *testing.T) {
		topic := "nonexistent-topic"
		stored, err := c.StoreOffsets([]TopicPartition{
			{Topic: &topic, Partition: 0, Offset: 1},
		})
		if err != nil {
			kafkaErr, ok := err.(Error)
			if ok && kafkaErr.Code() == ErrUnknownPartition {
				t.Logf("Got expected ErrUnknownPartition: %v", kafkaErr)
			} else {
				t.Logf("StoreOffsets returned error: %v", err)
			}
		}
		if len(stored) > 0 && stored[0].Error != nil {
			if stored[0].Error.(Error).Code() == ErrUnknownPartition {
				t.Logf("TopicPartition has expected ErrUnknownPartition error")
			}
		}
	})

	t.Run("StoreMessageUnknownPartition", func(t *testing.T) {
		topic := "nonexistent-topic"
		msg := &Message{
			TopicPartition: TopicPartition{
				Topic:     &topic,
				Partition: 0,
				Offset:    1,
			},
		}
		stored, err := c.StoreMessage(msg)
		if err != nil {
			kafkaErr, ok := err.(Error)
			if ok && kafkaErr.Code() == ErrUnknownPartition {
				t.Logf("Got expected ErrUnknownPartition: %v", kafkaErr)
			} else {
				t.Logf("StoreMessage returned error: %v", err)
			}
		}
		if len(stored) > 0 && stored[0].Error != nil {
			if stored[0].Error.(Error).Code() == ErrUnknownPartition {
				t.Logf("TopicPartition has expected ErrUnknownPartition error")
			}
		}
	})

	t.Run("SeekUnknownPartition", func(t *testing.T) {
		topic := "nonexistent-topic"
		err := c.Seek(TopicPartition{
			Topic:     &topic,
			Partition: 999,
			Offset:    0,
		}, 100)
		if err != nil {
			t.Logf("Seek to unknown partition returned: %v", err)
		}
	})

	t.Run("AssignAndSeekPartitions", func(t *testing.T) {
		topic := "test-seek-topic"
		err := c.Assign([]TopicPartition{
			{Topic: &topic, Partition: 0},
		})
		if err != nil {
			t.Logf("Assign returned: %v", err)
		}

		seeked, err := c.SeekPartitions([]TopicPartition{
			{Topic: &topic, Partition: 0, Offset: OffsetBeginning},
		})
		if err != nil {
			t.Logf("SeekPartitions returned error: %v", err)
		}
		for _, tp := range seeked {
			if tp.Error != nil {
				t.Logf("SeekPartitions TopicPartition error: %v", tp.Error)
			}
		}
	})
}

// TestConsumerMaxPollExceededError tests error handling for max poll interval exceeded.
func TestConsumerMaxPollExceededError(t *testing.T) {
	t.Run("MaxPollExceededErrorCode", func(t *testing.T) {
		err := NewError(ErrMaxPollExceeded, "max poll interval exceeded", false)
		if err.Code() != ErrMaxPollExceeded {
			t.Errorf("Expected error code %v, got %v", ErrMaxPollExceeded, err.Code())
		}
		if err.IsFatal() {
			t.Error("MaxPollExceeded error should not be fatal")
		}
		t.Logf("MaxPollExceeded error string: %s", err.String())
	})

	t.Run("MaxPollExceededErrorProperties", func(t *testing.T) {
		err := NewError(ErrMaxPollExceeded, "application poll interval exceeded", false)

		if err.IsTimeout() {
			t.Error("MaxPollExceeded should not be classified as a timeout error")
		}

		if err.IsRetriable() {
			t.Error("MaxPollExceeded should not be retriable by default")
		}

		if err.TxnRequiresAbort() {
			t.Error("MaxPollExceeded should not require transaction abort")
		}
	})

	t.Run("ConsumerWithShortMaxPollInterval", func(t *testing.T) {
		c, err := NewConsumer(&ConfigMap{
			"group.id":             "test-max-poll",
			"socket.timeout.ms":    10,
			"session.timeout.ms":   10,
			"max.poll.interval.ms": 1000,
		})
		if err != nil {
			t.Fatalf("Failed to create consumer: %s", err)
		}
		defer c.Close()

		t.Logf("Consumer created with max.poll.interval.ms=1000")
	})
}

// TestConsumerErrorMessageHandling tests how errors are handled in message context.
func TestConsumerErrorMessageHandling(t *testing.T) {
	c, err := NewConsumer(&ConfigMap{
		"group.id":          "test-error-message-handling",
		"socket.timeout.ms": 10,
		"session.timeout.ms": 10,
	})
	if err != nil {
		t.Fatalf("Failed to create consumer: %s", err)
	}
	defer c.Close()

	topic := "test-topic"

	t.Run("MessageWithError", func(t *testing.T) {
		testErr := NewError(ErrOffsetOutOfRange, "test offset error", false)
		msg := &Message{
			TopicPartition: TopicPartition{
				Topic:     &topic,
				Partition: 0,
				Offset:    100,
				Error:     testErr,
			},
			Value: []byte("test-value"),
		}

		if msg.TopicPartition.Error == nil {
			t.Error("Expected message to have error set")
		}

		kafkaErr, ok := msg.TopicPartition.Error.(Error)
		if !ok {
			t.Error("Expected error to be of type Error")
		}

		if kafkaErr.Code() != ErrOffsetOutOfRange {
			t.Errorf("Expected ErrOffsetOutOfRange, got %v", kafkaErr.Code())
		}
	})

	t.Run("CommitMessageWithError", func(t *testing.T) {
		testErr := NewError(ErrKeyDeserialization, "deserialization failed", false)
		msg := &Message{
			TopicPartition: TopicPartition{
				Topic:     &topic,
				Partition: 0,
				Offset:    100,
				Error:     testErr,
			},
		}

		_, err := c.CommitMessage(msg)
		if err == nil {
			t.Error("Expected CommitMessage to fail for message with error")
		} else {
			kafkaErr, ok := err.(Error)
			if ok && kafkaErr.Code() == ErrInvalidArg {
				t.Logf("Got expected ErrInvalidArg when committing errored message: %v", kafkaErr)
			} else {
				t.Logf("CommitMessage returned: %v", err)
			}
		}
	})

	t.Run("StoreMessageWithError", func(t *testing.T) {
		testErr := NewError(ErrValueDeserialization, "deserialization failed", false)
		msg := &Message{
			TopicPartition: TopicPartition{
				Topic:     &topic,
				Partition: 0,
				Offset:    100,
				Error:     testErr,
			},
		}

		_, err := c.StoreMessage(msg)
		if err == nil {
			t.Error("Expected StoreMessage to fail for message with error")
		} else {
			kafkaErr, ok := err.(Error)
			if ok && kafkaErr.Code() == ErrInvalidArg {
				t.Logf("Got expected ErrInvalidArg when storing errored message: %v", kafkaErr)
			} else {
				t.Logf("StoreMessage returned: %v", err)
			}
		}
	})

	t.Run("StoreMessageWithNegativeOffset", func(t *testing.T) {
		msg := &Message{
			TopicPartition: TopicPartition{
				Topic:     &topic,
				Partition: 0,
				Offset:    -1,
			},
		}

		_, err := c.StoreMessage(msg)
		if err == nil {
			t.Error("Expected StoreMessage to fail for message with negative offset")
		} else {
			kafkaErr, ok := err.(Error)
			if ok && kafkaErr.Code() == ErrInvalidArg {
				t.Logf("Got expected ErrInvalidArg for negative offset: %v", kafkaErr)
			} else {
				t.Logf("StoreMessage returned: %v", err)
			}
		}
	})
}

// TestConsumerErrorEventHandling tests error event handling in consumer poll.
func TestConsumerErrorEventHandling(t *testing.T) {
	c, err := NewConsumer(&ConfigMap{
		"group.id":          "test-error-event-handling",
		"socket.timeout.ms": 10,
		"session.timeout.ms": 10,
	})
	if err != nil {
		t.Fatalf("Failed to create consumer: %s", err)
	}
	defer c.Close()

	t.Run("PollReturnsNilOnTimeout", func(t *testing.T) {
		ev := c.Poll(10)
		if ev != nil {
			switch e := ev.(type) {
			case Error:
				t.Logf("Poll returned error event: %v", e)
			default:
				t.Logf("Poll returned event: %v", ev)
			}
		} else {
			t.Log("Poll returned nil (timeout)")
		}
	})

	t.Run("ReadMessageTimeout", func(t *testing.T) {
		msg, err := c.ReadMessage(10 * time.Millisecond)
		if err != nil {
			kafkaErr, ok := err.(Error)
			if ok {
				if kafkaErr.IsTimeout() {
					t.Logf("ReadMessage timed out as expected: %v", kafkaErr)
				} else {
					t.Logf("ReadMessage returned error: %v (code: %v)", kafkaErr, kafkaErr.Code())
				}
			}
		}
		if msg != nil {
			t.Logf("ReadMessage returned message: %v", msg)
		}
	})
}

// TestConsumerMultipleErrorScenarios tests handling of multiple error scenarios together.
func TestConsumerMultipleErrorScenarios(t *testing.T) {
	c, err := NewConsumer(&ConfigMap{
		"group.id":                 "test-multiple-errors",
		"socket.timeout.ms":        10,
		"session.timeout.ms":       10,
		"enable.auto.offset.store": false,
	})
	if err != nil {
		t.Fatalf("Failed to create consumer: %s", err)
	}
	defer c.Close()

	topic := "test-topic"

	t.Run("SequentialErrorOperations", func(t *testing.T) {
		_, err := c.Commit()
		if err != nil {
			t.Logf("Commit without assignment: %v", err)
		}

		_, err = c.StoreOffsets([]TopicPartition{
			{Topic: &topic, Partition: 0, Offset: 100},
		})
		if err != nil {
			t.Logf("StoreOffsets without assignment: %v", err)
		}

		err = c.Seek(TopicPartition{
			Topic:     &topic,
			Partition: 0,
			Offset:    0,
		}, 100)
		if err != nil {
			t.Logf("Seek without assignment: %v", err)
		}
	})

	t.Run("ErrorAfterClose", func(t *testing.T) {
		c2, err := NewConsumer(&ConfigMap{
			"group.id":          "test-close-errors",
			"socket.timeout.ms": 10,
			"session.timeout.ms": 10,
		})
		if err != nil {
			t.Fatalf("Failed to create consumer: %s", err)
		}

		err = c2.Close()
		if err != nil {
			t.Fatalf("Failed to close consumer: %s", err)
		}

		err = c2.Subscribe("test-topic", nil)
		if err == nil {
			t.Error("Expected error when subscribing on closed consumer")
		} else {
			kafkaErr, ok := err.(Error)
			if ok && kafkaErr.Code() == ErrState {
				t.Logf("Got expected ErrState on closed consumer: %v", kafkaErr)
			} else {
				t.Logf("Subscribe on closed consumer returned: %v", err)
			}
		}

		_, err = c2.Commit()
		if err == nil {
			t.Error("Expected error when committing on closed consumer")
		} else {
			t.Logf("Commit on closed consumer returned: %v", err)
		}
	})
}
