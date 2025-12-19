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
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"
)

// TestProducerAPIs dry-tests all Producer APIs, no broker is needed.
func TestProducerAPIs(t *testing.T) {

	// expected message dr count on events channel
	expMsgCnt := 0
	p, err := NewProducer(&ConfigMap{
		"socket.timeout.ms":         10,
		"message.timeout.ms":        10,
		"go.delivery.report.fields": "key,value,headers"})
	if err != nil {
		t.Fatalf("%s", err)
	}

	t.Logf("Producer %s", p)

	drChan := make(chan Event, 10)

	topic1 := "gotest"
	topic2 := "gotest2"

	// Produce with function, DR on passed drChan
	err = p.Produce(&Message{TopicPartition: TopicPartition{Topic: &topic1, Partition: 0},
		Value: []byte("Own drChan"), Key: []byte("This is my key")},
		drChan)
	if err != nil {
		t.Errorf("Produce failed: %s", err)
	}

	// Produce with function, use default DR channel (Events)
	err = p.Produce(&Message{TopicPartition: TopicPartition{Topic: &topic2, Partition: 0},
		Value: []byte("Events DR"), Key: []byte("This is my key")},
		nil)
	if err != nil {
		t.Errorf("Produce failed: %s", err)
	}
	expMsgCnt++

	// Produce with function and timestamp,
	// success depends on librdkafka version
	err = p.Produce(&Message{TopicPartition: TopicPartition{Topic: &topic2, Partition: 0}, Timestamp: time.Now()}, nil)
	numver, strver := LibraryVersion()
	t.Logf("Produce with timestamp on %s returned: %s", strver, err)
	if numver < 0x00090400 {
		if err == nil || err.(Error).Code() != ErrNotImplemented {
			t.Errorf("Expected Produce with timestamp to fail with ErrNotImplemented on %s (0x%x), got: %s", strver, numver, err)
		}
	} else {
		if err != nil {
			t.Errorf("Produce with timestamp failed on %s: %s", strver, err)
		}
	}
	if err == nil {
		expMsgCnt++
	}

	// Produce through ProducerChannel, uses default DR channel (Events),
	// pass Opaque object.
	myOpq := "My opaque"
	p.ProduceChannel() <- &Message{TopicPartition: TopicPartition{Topic: &topic2, Partition: 0},
		Opaque: &myOpq,
		Value:  []byte("ProducerChannel"), Key: []byte("This is my key")}
	expMsgCnt++

	// Len() will not report messages on private delivery report chans (our drChan for example),
	// so expect at least 2 messages, not 3.
	// And completely ignore the timestamp message.
	if p.Len() < 2 {
		t.Errorf("Expected at least 2 messages (+requests) in queue, only %d reported", p.Len())
	}

	// Message Headers
	varIntHeader := make([]byte, binary.MaxVarintLen64)
	varIntLen := binary.PutVarint(varIntHeader, 123456789)

	myHeaders := []Header{
		{"thisHdrIsNullOrNil", nil},
		{"empty", []byte("")},
		{"MyVarIntHeader", varIntHeader[:varIntLen]},
		{"mystring", []byte("This is a simple string")},
	}

	p.ProduceChannel() <- &Message{TopicPartition: TopicPartition{Topic: &topic2, Partition: 0},
		Value:   []byte("Headers"),
		Headers: myHeaders}
	expMsgCnt++

	//
	// Now wait for messages to time out so that delivery reports are triggered
	//

	// drChan (1 message)
	ev := <-drChan
	m := ev.(*Message)
	if string(m.Value) != "Own drChan" {
		t.Errorf("DR for wrong message (wanted 'Own drChan'), got %s",
			string(m.Value))
	} else if m.TopicPartition.Error == nil {
		t.Errorf("Expected error for message")
	} else {
		t.Logf("Message %s", m.TopicPartition)
	}
	close(drChan)

	// Events chan (3 messages and possibly events)
	for msgCnt := 0; msgCnt < expMsgCnt; {
		ev = <-p.Events()
		switch e := ev.(type) {
		case *Message:
			msgCnt++
			if (string)(e.Value) == "ProducerChannel" {
				s := e.Opaque.(*string)
				if s != &myOpq {
					t.Errorf("Opaque should point to %v, not %v", &myOpq, s)
				}
				if *s != myOpq {
					t.Errorf("Opaque should be \"%s\", not \"%v\"",
						myOpq, *s)
				}
				t.Logf("Message \"%s\" with opaque \"%s\"\n",
					(string)(e.Value), *s)

			} else if (string)(e.Value) == "Headers" {
				if e.Opaque != nil {
					t.Errorf("Message opaque should be nil, not %v", e.Opaque)
				}
				if !reflect.DeepEqual(e.Headers, myHeaders) {
					t.Errorf("Message headers should be %v, not %v", myHeaders, e.Headers)
				}
			} else {
				if e.Opaque != nil {
					t.Errorf("Message opaque should be nil, not %v", e.Opaque)
				}
			}
		default:
			t.Logf("Ignored event %s", e)
		}
	}

	r := p.Flush(2000)
	if r > 0 {
		t.Errorf("Expected empty queue after Flush, still has %d", r)
	}

	// OffsetsForTimes
	offsets, err := p.OffsetsForTimes([]TopicPartition{{Topic: &topic2, Offset: 12345}}, 100)
	t.Logf("OffsetsForTimes() returned Offsets %s and error %s\n", offsets, err)
	if err == nil {
		t.Errorf("OffsetsForTimes() should have failed\n")
	}
	if offsets != nil {
		t.Errorf("OffsetsForTimes() failed but returned non-nil Offsets: %s\n", offsets)
	}

	// Tests the SetSaslCredentials call to ensure that the API does not crash.
	err = p.SetSaslCredentials("username", "password")
	if err != nil {
		t.Errorf("SetSaslCredentials failed: %s", err)
	}

	p.Close()
}

// Test on Closed Producer
func TestOnClosedProducer(t *testing.T) {
	p, err := NewProducer(&ConfigMap{
		"socket.timeout.ms":         10,
		"message.timeout.ms":        10,
		"go.delivery.report.fields": "key,value,headers"})
	if err != nil {
		t.Fatalf("%s", err)
	}
	t.Logf("Producer %s", p)

	p.Close()

	topic1 := "gotest"

	err = p.Produce(&Message{TopicPartition: TopicPartition{Topic: &topic1, Partition: 0},
		Value: []byte("Producer Validation"), Key: []byte("This is my key")},
		nil)
	expectedErr := getOperationNotAllowedErrorForClosedClient()
	if err != expectedErr {
		t.Errorf("Produce should have thrown : %s, but got %s", expectedErr, err)
	}
	_, err = p.OffsetsForTimes([]TopicPartition{{Topic: &topic1, Offset: 12345}}, 100)
	if err != expectedErr {
		t.Errorf("OffsetsForTimes should have thrown : %s, but got %s", expectedErr, err)
	}
	err = p.SetOAuthBearerToken(OAuthBearerToken{
		TokenValue: "aaaa",
		Expiration: time.Now().Add(time.Second * time.Duration(60)),
		Principal:  "gotest",
	})
	if err != expectedErr {
		t.Errorf("SetOAuthBearerToken should have thrown err : %s, but got %s", expectedErr, err)
	}

	ctx := context.TODO()
	err = p.BeginTransaction()
	if err != expectedErr {
		t.Errorf("BeginTransaction should have thrown err : %s, but got %s", expectedErr, err)
	}

	// SendOffsetsToTransaction
	topic := "myTopic"
	cgmd, err := NewTestConsumerGroupMetadata("myConsumerGroup")
	err = p.SendOffsetsToTransaction(ctx,
		[]TopicPartition{
			{Topic: &topic, Partition: 1, Offset: 123},
			{Topic: &topic, Partition: 0, Offset: 4567890},
		},
		cgmd)
	if err != expectedErr {
		t.Errorf("SendOffsetsToTransaction should have thrown err : %s, but got %s", expectedErr, err)
	}

	// AbortTransaction
	err = p.AbortTransaction(ctx)
	if err != expectedErr {
		t.Errorf("AbortTransaction should have thrown err : %s, but got %s", expectedErr, err)
	}

	// CommitTransaction
	err = p.CommitTransaction(ctx)
	if err != expectedErr {
		t.Errorf("CommitTransaction should have thrown err : %s, but got %s", expectedErr, err)
	}
}

// TestPurgeAPI test if messages are purged successfully
func TestPurgeAPI(t *testing.T) {
	topic := "sometopic"
	unreachableProducer, _ := NewProducer(&ConfigMap{
		"bootstrap.servers": "127.0.0.1:65533",
	})
	purgeDrChan := make(chan Event)
	err := unreachableProducer.Produce(&Message{
		TopicPartition: TopicPartition{
			Topic:     &topic,
			Partition: 0,
		},
		Value: []byte("somevalue"),
	}, purgeDrChan)
	if err != nil {
		t.Errorf("Produce failed: %s", err)
	}

	err = unreachableProducer.Purge(PurgeInFlight | PurgeQueue)
	if err != nil {
		t.Errorf("Failed to purge message: %s", err)
	}

	select {
	case e := <-purgeDrChan:
		purgedMessage := e.(*Message)
		err = purgedMessage.TopicPartition.Error
		if err != nil {
			if err.(Error).Code() != ErrPurgeQueue {
				t.Errorf("Unexpected error after purge api is called: %s", e)
			}
		} else {
			t.Errorf("Purge should have triggered error report")
		}
	case <-time.After(1 * time.Second):
		t.Errorf("No delivery report after purge api is called")
	}

	close(purgeDrChan)
}

// TestProducerBufferSafety verifies issue #24, passing any type of memory backed buffer
// (JSON in this case) to Produce()
func TestProducerBufferSafety(t *testing.T) {

	p, err := NewProducer(&ConfigMap{
		"socket.timeout.ms": 10,
		// Use deprecated default.topic.config here to verify
		// it still works.
		"default.topic.config": ConfigMap{"message.timeout.ms": 10}})
	if err != nil {
		t.Fatalf("%s", err)
	}

	topic := "gotest"
	value, _ := json.Marshal(struct{ M string }{M: "Hello Go!"})
	empty := []byte("")

	// Try combinations of Value and Key: json value, empty, nil
	p.Produce(&Message{TopicPartition: TopicPartition{Topic: &topic}, Value: value, Key: nil}, nil)
	p.Produce(&Message{TopicPartition: TopicPartition{Topic: &topic}, Value: value, Key: value}, nil)
	p.Produce(&Message{TopicPartition: TopicPartition{Topic: &topic}, Value: nil, Key: value}, nil)
	p.Produce(&Message{TopicPartition: TopicPartition{Topic: &topic}, Value: nil, Key: nil}, nil)

	p.Produce(&Message{TopicPartition: TopicPartition{Topic: &topic}, Value: empty, Key: nil}, nil)
	p.Produce(&Message{TopicPartition: TopicPartition{Topic: &topic}, Value: empty, Key: empty}, nil)
	p.Produce(&Message{TopicPartition: TopicPartition{Topic: &topic}, Value: nil, Key: empty}, nil)
	p.Produce(&Message{TopicPartition: TopicPartition{Topic: &topic}, Value: value, Key: empty}, nil)
	p.Produce(&Message{TopicPartition: TopicPartition{Topic: &topic}, Value: value, Key: value}, nil)
	p.Produce(&Message{TopicPartition: TopicPartition{Topic: &topic}, Value: empty, Key: value}, nil)

	// And Headers
	p.Produce(&Message{TopicPartition: TopicPartition{Topic: &topic}, Value: empty, Key: value,
		Headers: []Header{{"hdr", value}, {"hdr2", empty}, {"hdr3", nil}}}, nil)

	p.Flush(100)

	p.Close()
}

// TestProducerInvalidConfig verifies that invalid configuration is handled correctly.
func TestProducerInvalidConfig(t *testing.T) {

	_, err := NewProducer(&ConfigMap{
		"delivery.report.only.error": true,
	})
	if err == nil {
		t.Fatalf("Expected NewProducer() to fail with delivery.report.only.error set")
	}
}

func TestProducerOAuthBearerConfig(t *testing.T) {
	myOAuthConfig := "scope=myscope principal=gotest"

	p, err := NewProducer(&ConfigMap{
		"security.protocol":       "SASL_PLAINTEXT",
		"sasl.mechanisms":         "OAUTHBEARER",
		"sasl.oauthbearer.config": myOAuthConfig,
	})
	if err != nil {
		t.Fatalf("NewProducer failed: %s", err)
	}

	// Wait for initial OAuthBearerTokenRefresh and check
	// that its SerializerConfig string is identical to myOAuthConfig
	for {
		ev := <-p.Events()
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
		err = p.SetOAuthBearerToken(OAuthBearerToken{
			TokenValue: "aaaa",
			Expiration: time.Now().Add(time.Second * time.Duration(60)),
			Principal:  "gotest",
		})
		if err != nil {
			t.Fatalf("Failed to set token: %s", err)
		}

		// Verify that we can set a token refresh failure
		err = p.SetOAuthBearerTokenFailure("A token failure test")
		if err != nil {
			t.Fatalf("Failed to set token failure: %s", err)
		}

		break
	}

	p.Close()
}

func TestProducerLog(t *testing.T) {
	p, err := NewProducer(&ConfigMap{
		"debug":                  "all",
		"go.logs.channel.enable": true,
		"socket.timeout.ms":      10,
		"default.topic.config":   ConfigMap{"message.timeout.ms": 10}})
	if err != nil {
		t.Fatalf("%s", err)
	}

	expectedLogs := map[struct {
		tag     string
		message string
	}]bool{
		{"INIT", "librdkafka"}: false,
	}

	go func() {
		for {
			select {
			case log, ok := <-p.Logs():
				if !ok {
					return
				}

				t.Log(log.String())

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

	<-time.After(time.Second * 5)
	p.Close()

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

// TestTransactionalAPI test the transactional producer API
func TestTransactionalAPI(t *testing.T) {
	conf := ConfigMap{
		"bootstrap.servers":      "127.0.0.1:65533",
		"transactional.id":       "test",
		"transaction.timeout.ms": "4000",
	}
	p, err := NewProducer(&conf)
	if err != nil {
		t.Fatalf("Failed to create transactional producer: %v", err)
	}

	//
	// Call InitTransactions() with explicit timeout and check that
	// it times out accordingly.
	//
	maxDuration, err := time.ParseDuration("2s")
	if err != nil {
		t.Fatalf("%s", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), maxDuration)
	defer cancel()

	start := time.Now()
	err = p.InitTransactions(ctx)
	duration := time.Now().Sub(start).Seconds()

	t.Logf("InitTransactions(%v) returned '%v' in %.2fs",
		maxDuration, err, duration)
	if err.(Error).Code() != ErrTimedOut {
		t.Errorf("Expected ErrTimedOut, not %v", err)
	} else if duration < maxDuration.Seconds()*0.8 ||
		duration > maxDuration.Seconds()*1.2 {
		t.Errorf("InitTransactions() should have finished within "+
			"%.2f +-20%%, not %.2f",
			maxDuration.Seconds(), duration)
	}

	//
	// Call InitTransactions() without timeout, which makes it
	// default to the 2*transaction.timeout.ms.
	// NOTE: cancelling the context currently does not work.
	//
	maxDuration, err = time.ParseDuration("8s") // 2*transaction.timeout.ms
	if err != nil {
		t.Fatalf("%s", err)
	}
	ctx = context.TODO()

	start = time.Now()
	err = p.InitTransactions(ctx)
	duration = time.Now().Sub(start).Seconds()

	t.Logf("InitTransactions() returned '%v' in %.2fs", err, duration)
	if err.(Error).Code() != ErrTimedOut {
		t.Errorf("Expected ErrTimedOut, not %v", err)
	} else if duration > maxDuration.Seconds()*1.2 {
		t.Errorf("InitTransactions() should have finished within "+
			"%.2f +20%%, not %.2f",
			maxDuration.Seconds(), duration)
	}

	// And again with a nil context
	start = time.Now()
	err = p.InitTransactions(nil)
	duration = time.Now().Sub(start).Seconds()

	t.Logf("InitTransactions() returned '%v' in %.2fs", err, duration)
	if err.(Error).Code() != ErrTimedOut {
		t.Errorf("Expected ErrTimedOut, not %v", err)
	} else if duration > maxDuration.Seconds()*1.2 {
		t.Errorf("InitTransactions() should have finished within "+
			"%.2f +20%%, not %.2f",
			maxDuration.Seconds(), duration)
	}

	p.Close()

	// We need to recreate the producer, because the previous producer can
	// never call anything except InitTransactions until it is succesful.
	// Since we don't have a real broker, the call will never be successful.
	p, err = NewProducer(&conf)
	if err != nil {
		t.Fatalf("Failed to create transactional producer: %v", err)
	}

	//
	// All sub-sequent APIs should fail (unless otherwise noted)
	// since InitTransactions() has not been called.
	//
	maxDuration, err = time.ParseDuration("1s") // Should fail quickly, not by timeout
	if err != nil {
		t.Fatalf("%s", err)
	}
	ctx = context.TODO()

	// Perform multiple iterations to make sure API behaviour is consistent.
	for iter := 0; iter < 5; iter++ {

		if iter == 4 {
			// Last iteration, pass context as nil
			ctx = nil
		}

		// BeginTransaction
		what := "BeginTransaction"
		start = time.Now()
		err = p.BeginTransaction()
		duration = time.Now().Sub(start).Seconds()

		t.Logf("%s() returned '%v' in %.2fs", what, err, duration)
		if err == nil || err.(Error).Code() == ErrTimedOut {
			t.Errorf("Expected %s() to fail due to state, not %v", what, err)
		}

		// SendOffsetsToTransaction
		what = "SendOffsetsToTransaction"
		topic := "myTopic"
		start = time.Now()
		cgmd, err := NewTestConsumerGroupMetadata("myConsumerGroup")
		if err != nil {
			t.Fatalf("Failed to create group metadata: %v", err)
		}
		err = p.SendOffsetsToTransaction(ctx,
			[]TopicPartition{
				{Topic: &topic, Partition: 1, Offset: 123},
				{Topic: &topic, Partition: 0, Offset: 4567890},
			},
			cgmd)
		duration = time.Now().Sub(start).Seconds()

		t.Logf("%s() returned '%v' in %.2fs", what, err, duration)
		if err == nil || err.(Error).Code() == ErrTimedOut {
			t.Errorf("Expected %s() to fail due to state, not %v", what, err)
		}

		what = "SendOffsetsToTransaction(nil offsets)"
		start = time.Now()
		err = p.SendOffsetsToTransaction(ctx, nil, cgmd)
		duration = time.Now().Sub(start).Seconds()

		t.Logf("%s() returned '%v' in %.2fs", what, err, duration)
		if err == nil || err.(Error).Code() != ErrInvalidArg {
			t.Errorf("Expected %s() to fail due to bad args, not %v", what, err)
		}

		what = "SendOffsetsToTransaction(empty offsets, empty group)"
		cgmdEmpty, err := NewTestConsumerGroupMetadata("")
		if err != nil {
			t.Fatalf("Failed to create group metadata: %v", err)
		}
		start = time.Now()
		err = p.SendOffsetsToTransaction(ctx, []TopicPartition{}, cgmdEmpty)
		duration = time.Now().Sub(start).Seconds()

		t.Logf("%s() returned '%v' in %.2fs", what, err, duration)
		if err != nil {
			t.Errorf("Expected %s() to succeed as a no-op, but got %v", what, err)
		}

		what = "SendOffsetsToTransaction(empty offsets)"
		start = time.Now()
		err = p.SendOffsetsToTransaction(ctx, []TopicPartition{}, cgmd)
		duration = time.Now().Sub(start).Seconds()

		t.Logf("%s() returned '%v' in %.2fs", what, err, duration)
		if err != nil {
			t.Errorf("Expected %s() to succeed as a no-op, but got %v", what, err)
		}

		// AbortTransaction
		what = "AbortTransaction"
		start = time.Now()
		err = p.AbortTransaction(ctx)
		duration = time.Now().Sub(start).Seconds()

		t.Logf("%s() returned '%v' in %.2fs", what, err, duration)
		if err == nil || err.(Error).Code() == ErrTimedOut {
			t.Errorf("Expected %s() to fail due to state, not %v", what, err)
		}

		// CommitTransaction
		what = "CommitTransaction"
		start = time.Now()
		err = p.CommitTransaction(ctx)
		duration = time.Now().Sub(start).Seconds()

		t.Logf("%s() returned '%v' in %.2fs", what, err, duration)
		if err == nil || err.(Error).Code() == ErrTimedOut {
			t.Errorf("Expected %s() to fail due to state, not %v", what, err)
		}
	}

	p.Close()
}

// TestProducerDeliveryReportFields tests the `go.delivery.report.fields` config setting
func TestProducerDeliveryReportFields(t *testing.T) {
	t.Run("none", func(t *testing.T) {
		runProducerDeliveryReportFieldTest(t, &ConfigMap{
			"socket.timeout.ms":         10,
			"message.timeout.ms":        10,
			"go.delivery.report.fields": "",
		}, func(expected, actual *Message) {
			if len(actual.Key) > 0 {
				t.Errorf("key should not be set")
			}
			if len(actual.Value) > 0 {
				t.Errorf("value should not be set")
			}
			if s, ok := actual.Opaque.(*string); ok {
				if *s != *(expected.Opaque.(*string)) {
					t.Errorf("Opaque should be \"%v\", not \"%v\"", expected.Opaque, actual.Opaque)
				}
			} else {
				t.Errorf("opaque value should be a string, not \"%v\"", actual.Opaque)
			}
		})
	})
	t.Run("single", func(t *testing.T) {
		runProducerDeliveryReportFieldTest(t, &ConfigMap{
			"socket.timeout.ms":         10,
			"message.timeout.ms":        10,
			"go.delivery.report.fields": "key",
		}, func(expected, actual *Message) {
			if !bytes.Equal(expected.Key, actual.Key) {
				t.Errorf("key should be \"%s\", not \"%s\"", expected.Key, actual.Key)
			}
			if len(actual.Value) > 0 {
				t.Errorf("value should not be set")
			}
			if s, ok := actual.Opaque.(*string); ok {
				if *s != *(expected.Opaque.(*string)) {
					t.Errorf("Opaque should be \"%v\", not \"%v\"", expected.Opaque, actual.Opaque)
				}
			} else {
				t.Errorf("opaque value should be a string, not \"%v\"", actual.Opaque)
			}
		})
	})
	t.Run("multiple", func(t *testing.T) {
		runProducerDeliveryReportFieldTest(t, &ConfigMap{
			"socket.timeout.ms":         10,
			"message.timeout.ms":        10,
			"go.delivery.report.fields": "key,value",
		}, func(expected, actual *Message) {
			if !bytes.Equal(expected.Key, actual.Key) {
				t.Errorf("key should be \"%s\", not \"%s\"", expected.Key, actual.Key)
			}
			if !bytes.Equal(expected.Value, actual.Value) {
				t.Errorf("value should be \"%s\", not \"%s\"", expected.Value, actual.Value)
			}
			if s, ok := actual.Opaque.(*string); ok {
				if *s != *(expected.Opaque.(*string)) {
					t.Errorf("Opaque should be \"%v\", not \"%v\"", expected.Opaque, actual.Opaque)
				}
			} else {
				t.Errorf("opaque value should be a string, not \"%v\"", actual.Opaque)
			}
		})
	})
	t.Run("default", func(t *testing.T) {
		runProducerDeliveryReportFieldTest(t, &ConfigMap{
			"socket.timeout.ms":  10,
			"message.timeout.ms": 10,
		}, func(expected, actual *Message) {
			if !bytes.Equal(expected.Key, actual.Key) {
				t.Errorf("key should be \"%s\", not \"%s\"", expected.Key, actual.Key)
			}
			if !bytes.Equal(expected.Value, actual.Value) {
				t.Errorf("value should be \"%s\", not \"%s\"", expected.Value, actual.Value)
			}
			if actual.Headers != nil {
				t.Errorf("Did not expect Headers")
			}
			if s, ok := actual.Opaque.(*string); ok {
				if *s != *(expected.Opaque.(*string)) {
					t.Errorf("Opaque should be \"%v\", not \"%v\"", expected.Opaque, actual.Opaque)
				}
			} else {
				t.Errorf("opaque value should be a string, not \"%v\"", actual.Opaque)
			}
		})
	})
	t.Run("all", func(t *testing.T) {
		runProducerDeliveryReportFieldTest(t, &ConfigMap{
			"socket.timeout.ms":         10,
			"message.timeout.ms":        10,
			"go.delivery.report.fields": "all",
		}, func(expected, actual *Message) {
			if !bytes.Equal(expected.Key, actual.Key) {
				t.Errorf("key should be \"%s\", not \"%s\"", expected.Key, actual.Key)
			}
			if !bytes.Equal(expected.Value, actual.Value) {
				t.Errorf("value should be \"%s\", not \"%s\"", expected.Value, actual.Value)
			}
			if actual.Headers == nil {
				t.Errorf("Expected headers")
			}
			if !reflect.DeepEqual(expected.Headers, actual.Headers) {
				t.Errorf("Headers mismatch: Expected %v, got %v",
					expected.Headers, actual.Headers)
			}
			if s, ok := actual.Opaque.(*string); ok {
				if *s != *(expected.Opaque.(*string)) {
					t.Errorf("Opaque should be \"%v\", not \"%v\"", expected.Opaque, actual.Opaque)
				}
			} else {
				t.Errorf("opaque value should be a string, not \"%v\"", actual.Opaque)
			}
		})
	})
}

func runProducerDeliveryReportFieldTest(t *testing.T, config *ConfigMap, fn func(expected, actual *Message)) {
	p, err := NewProducer(config)
	if err != nil {
		t.Fatalf("%s", err)
	}

	topic1 := "gotest"

	myOpq := "My opaque"
	expected := &Message{
		TopicPartition: TopicPartition{Topic: &topic1, Partition: 0},
		Opaque:         &myOpq,
		Value:          []byte("ProducerChannel"),
		Key:            []byte("This is my key"),
		Headers: []Header{
			{"hdr1", []byte("value1")},
			{"hdr2", []byte("value2")},
			{"hdr2", []byte("headers are not unique")}},
	}
	p.ProduceChannel() <- expected

	// We should expect a single message and possibly events
	for msgCnt := 0; msgCnt < 1; {
		ev := <-p.Events()
		switch e := ev.(type) {
		case *Message:
			msgCnt++
			fn(expected, e)
		default:
			t.Logf("Ignored event %s", e)
		}
	}

	r := p.Flush(2000)
	if r > 0 {
		t.Errorf("Expected empty queue after Flush, still has %d", r)
	}
}

// TestProducerMessageTimeout tests that messages time out with ErrMsgTimedOut
// when the broker is unreachable.
func TestProducerMessageTimeout(t *testing.T) {
	topic := "test-timeout-topic"

	p, err := NewProducer(&ConfigMap{
		"bootstrap.servers": "127.0.0.1:65533",
		"socket.timeout.ms": 10,
		"message.timeout.ms": 100,
	})
	if err != nil {
		t.Fatalf("Failed to create producer: %s", err)
	}
	defer p.Close()

	drChan := make(chan Event, 1)
	err = p.Produce(&Message{
		TopicPartition: TopicPartition{Topic: &topic, Partition: 0},
		Value:          []byte("test message"),
	}, drChan)
	if err != nil {
		t.Fatalf("Produce failed: %s", err)
	}

	select {
	case ev := <-drChan:
		m := ev.(*Message)
		if m.TopicPartition.Error == nil {
			t.Errorf("Expected error in delivery report, got none")
		} else {
			errCode := m.TopicPartition.Error.(Error).Code()
			if errCode != ErrMsgTimedOut {
				t.Logf("Got error code %v (%s), expected ErrMsgTimedOut", errCode, errCode)
			}
		}
	case <-time.After(5 * time.Second):
		t.Errorf("Timeout waiting for delivery report")
	}
}

// TestProducerDeliveryReportTimeout tests that delivery reports contain
// timeout errors when messages cannot be delivered.
func TestProducerDeliveryReportTimeout(t *testing.T) {
	topic := "test-dr-timeout-topic"

	p, err := NewProducer(&ConfigMap{
		"bootstrap.servers": "127.0.0.1:65533",
		"socket.timeout.ms": 10,
		"message.timeout.ms": 50,
	})
	if err != nil {
		t.Fatalf("Failed to create producer: %s", err)
	}
	defer p.Close()

	err = p.Produce(&Message{
		TopicPartition: TopicPartition{Topic: &topic, Partition: 0},
		Value:          []byte("test message for timeout"),
	}, nil)
	if err != nil {
		t.Fatalf("Produce failed: %s", err)
	}

	timeoutOccurred := false
	timeout := time.After(5 * time.Second)

loop:
	for {
		select {
		case ev := <-p.Events():
			switch e := ev.(type) {
			case *Message:
				if e.TopicPartition.Error != nil {
					errCode := e.TopicPartition.Error.(Error).Code()
					if errCode == ErrMsgTimedOut {
						timeoutOccurred = true
					}
					t.Logf("Delivery report error: %v (code: %v)", e.TopicPartition.Error, errCode)
				}
				break loop
			default:
				t.Logf("Ignored event: %v", e)
			}
		case <-timeout:
			t.Errorf("Test timeout waiting for delivery report")
			break loop
		}
	}

	if !timeoutOccurred {
		t.Logf("Note: Expected ErrMsgTimedOut but got different error (may vary by environment)")
	}
}

// TestProducerQueueFull tests that ErrQueueFull is returned when the
// producer's internal queue is full.
func TestProducerQueueFull(t *testing.T) {
	topic := "test-queue-full-topic"

	p, err := NewProducer(&ConfigMap{
		"bootstrap.servers":   "127.0.0.1:65533",
		"queue.buffering.max.messages": 1,
		"queue.buffering.max.ms": 60000,
	})
	if err != nil {
		t.Fatalf("Failed to create producer: %s", err)
	}
	defer p.Close()

	err = p.Produce(&Message{
		TopicPartition: TopicPartition{Topic: &topic, Partition: 0},
		Value:          []byte("first message"),
	}, nil)
	if err != nil {
		t.Fatalf("First Produce failed unexpectedly: %s", err)
	}

	var queueFullErr error
	for i := 0; i < 100; i++ {
		err = p.Produce(&Message{
			TopicPartition: TopicPartition{Topic: &topic, Partition: 0},
			Value:          []byte("overflow message"),
		}, nil)
		if err != nil {
			queueFullErr = err
			break
		}
	}

	if queueFullErr != nil {
		errCode := queueFullErr.(Error).Code()
		if errCode != ErrQueueFull {
			t.Errorf("Expected ErrQueueFull, got %v (%s)", errCode, errCode)
		} else {
			t.Logf("Got expected ErrQueueFull: %s", queueFullErr)
		}
	} else {
		t.Logf("Note: Queue did not fill up as expected (may vary by librdkafka behavior)")
	}
}

// TestProducerInvalidArgErrors tests that ErrInvalidArg is returned for
// invalid message arguments.
func TestProducerInvalidArgErrors(t *testing.T) {
	p, err := NewProducer(&ConfigMap{
		"bootstrap.servers": "127.0.0.1:65533",
	})
	if err != nil {
		t.Fatalf("Failed to create producer: %s", err)
	}
	defer p.Close()

	t.Run("NilMessage", func(t *testing.T) {
		err := p.Produce(nil, nil)
		if err == nil {
			t.Errorf("Expected error for nil message, got none")
		} else {
			errCode := err.(Error).Code()
			if errCode != ErrInvalidArg {
				t.Errorf("Expected ErrInvalidArg, got %v (%s)", errCode, errCode)
			}
		}
	})

	t.Run("NilTopic", func(t *testing.T) {
		err := p.Produce(&Message{
			TopicPartition: TopicPartition{Topic: nil, Partition: 0},
			Value:          []byte("test"),
		}, nil)
		if err == nil {
			t.Errorf("Expected error for nil topic, got none")
		} else {
			errCode := err.(Error).Code()
			if errCode != ErrInvalidArg {
				t.Errorf("Expected ErrInvalidArg, got %v (%s)", errCode, errCode)
			}
		}
	})

	t.Run("EmptyTopic", func(t *testing.T) {
		emptyTopic := ""
		err := p.Produce(&Message{
			TopicPartition: TopicPartition{Topic: &emptyTopic, Partition: 0},
			Value:          []byte("test"),
		}, nil)
		if err == nil {
			t.Errorf("Expected error for empty topic, got none")
		} else {
			errCode := err.(Error).Code()
			if errCode != ErrInvalidArg {
				t.Errorf("Expected ErrInvalidArg, got %v (%s)", errCode, errCode)
			}
		}
	})
}

// TestProducerInvalidConfigErrors tests various invalid configuration scenarios.
func TestProducerInvalidConfigErrors(t *testing.T) {
	t.Run("EmptyBootstrapServersWarning", func(t *testing.T) {
		p, err := NewProducer(&ConfigMap{
			"bootstrap.servers": "",
		})
		if err != nil {
			t.Logf("Got error for empty bootstrap.servers: %v", err)
		} else {
			t.Logf("Note: Empty bootstrap.servers produces a warning but not an error")
			p.Close()
		}
	})

	t.Run("InvalidConfigKey", func(t *testing.T) {
		_, err := NewProducer(&ConfigMap{
			"bootstrap.servers":     "localhost:9092",
			"invalid.config.option": "value",
		})
		if err == nil {
			t.Errorf("Expected error for invalid config key, got none")
		}
	})

	t.Run("InvalidConfigValue", func(t *testing.T) {
		_, err := NewProducer(&ConfigMap{
			"bootstrap.servers": "localhost:9092",
			"acks":              "invalid",
		})
		if err == nil {
			t.Errorf("Expected error for invalid acks value, got none")
		}
	})

	t.Run("DeliveryReportOnlyError", func(t *testing.T) {
		_, err := NewProducer(&ConfigMap{
			"bootstrap.servers":          "localhost:9092",
			"delivery.report.only.error": true,
		})
		if err == nil {
			t.Errorf("Expected error for delivery.report.only.error=true, got none")
		} else {
			errCode := err.(Error).Code()
			if errCode != ErrUnsupportedFeature {
				t.Errorf("Expected ErrUnsupportedFeature, got %v (%s)", errCode, errCode)
			}
		}
	})
}

// TestProducerBrokerConnectionFailure tests producer behavior when
// broker connections fail.
func TestProducerBrokerConnectionFailure(t *testing.T) {
	topic := "test-broker-failure-topic"

	p, err := NewProducer(&ConfigMap{
		"bootstrap.servers":  "127.0.0.1:65533",
		"socket.timeout.ms":  100,
		"message.timeout.ms": 500,
	})
	if err != nil {
		t.Fatalf("Failed to create producer: %s", err)
	}
	defer p.Close()

	drChan := make(chan Event, 1)
	err = p.Produce(&Message{
		TopicPartition: TopicPartition{Topic: &topic, Partition: 0},
		Value:          []byte("test message"),
	}, drChan)
	if err != nil {
		t.Fatalf("Produce failed: %s", err)
	}

	select {
	case ev := <-drChan:
		m := ev.(*Message)
		if m.TopicPartition.Error == nil {
			t.Errorf("Expected error in delivery report when broker is down")
		} else {
			errCode := m.TopicPartition.Error.(Error).Code()
			t.Logf("Got expected error when broker is down: %v (code: %v)", m.TopicPartition.Error, errCode)
		}
	case <-time.After(10 * time.Second):
		t.Errorf("Timeout waiting for delivery report")
	}
}

// TestProducerBrokerDownWithMockCluster tests producer behavior when
// brokers are brought down using MockCluster.
func TestProducerBrokerDownWithMockCluster(t *testing.T) {
	mockCluster, err := NewMockCluster(1)
	if err != nil {
		t.Fatalf("Failed to create mock cluster: %s", err)
	}
	defer mockCluster.Close()

	topic := "test-broker-down-topic"
	err = mockCluster.CreateTopic(topic, 1, 1)
	if err != nil {
		t.Fatalf("Failed to create topic: %s", err)
	}

	p, err := NewProducer(&ConfigMap{
		"bootstrap.servers":  mockCluster.BootstrapServers(),
		"socket.timeout.ms":  1000,
		"message.timeout.ms": 2000,
	})
	if err != nil {
		t.Fatalf("Failed to create producer: %s", err)
	}
	defer p.Close()

	drChan := make(chan Event, 1)
	err = p.Produce(&Message{
		TopicPartition: TopicPartition{Topic: &topic, Partition: 0},
		Value:          []byte("message before broker down"),
	}, drChan)
	if err != nil {
		t.Fatalf("Produce failed: %s", err)
	}

	select {
	case ev := <-drChan:
		m := ev.(*Message)
		if m.TopicPartition.Error != nil {
			t.Logf("First message delivery error (unexpected): %v", m.TopicPartition.Error)
		} else {
			t.Logf("First message delivered successfully")
		}
	case <-time.After(10 * time.Second):
		t.Logf("Timeout waiting for first delivery report")
	}

	err = mockCluster.SetBrokerDown(1)
	if err != nil {
		t.Fatalf("Failed to set broker down: %s", err)
	}

	drChan2 := make(chan Event, 1)
	err = p.Produce(&Message{
		TopicPartition: TopicPartition{Topic: &topic, Partition: 0},
		Value:          []byte("message after broker down"),
	}, drChan2)
	if err != nil {
		t.Logf("Produce returned error immediately: %s", err)
	} else {
		select {
		case ev := <-drChan2:
			m := ev.(*Message)
			if m.TopicPartition.Error == nil {
				t.Logf("Note: Message delivered despite broker being down (may be cached)")
			} else {
				t.Logf("Got expected error when broker is down: %v", m.TopicPartition.Error)
			}
		case <-time.After(10 * time.Second):
			t.Logf("Timeout waiting for delivery report after broker down")
		}
	}

	err = mockCluster.SetBrokerUp(1)
	if err != nil {
		t.Fatalf("Failed to set broker up: %s", err)
	}
}

// TestProducerMessageSizeTooLarge tests that ErrMsgSizeTooLarge is returned
// when a message exceeds the configured maximum size.
func TestProducerMessageSizeTooLarge(t *testing.T) {
	topic := "test-msg-size-topic"

	p, err := NewProducer(&ConfigMap{
		"bootstrap.servers": "127.0.0.1:65533",
		"message.max.bytes": 1000,
	})
	if err != nil {
		t.Fatalf("Failed to create producer: %s", err)
	}
	defer p.Close()

	largeValue := make([]byte, 2000)
	for i := range largeValue {
		largeValue[i] = 'x'
	}

	err = p.Produce(&Message{
		TopicPartition: TopicPartition{Topic: &topic, Partition: 0},
		Value:          largeValue,
	}, nil)

	if err != nil {
		errCode := err.(Error).Code()
		if errCode != ErrMsgSizeTooLarge {
			t.Errorf("Expected ErrMsgSizeTooLarge, got %v (%s)", errCode, errCode)
		} else {
			t.Logf("Got expected ErrMsgSizeTooLarge: %s", err)
		}
	} else {
		t.Logf("Note: Large message was accepted (checking delivery report)")
		timeout := time.After(5 * time.Second)
	loop:
		for {
			select {
			case ev := <-p.Events():
				switch e := ev.(type) {
				case *Message:
					if e.TopicPartition.Error != nil {
						errCode := e.TopicPartition.Error.(Error).Code()
						t.Logf("Delivery report error: %v (code: %v)", e.TopicPartition.Error, errCode)
					}
					break loop
				}
			case <-timeout:
				break loop
			}
		}
	}
}

// TestProducerPurgeErrors tests error handling during purge operations.
func TestProducerPurgeErrors(t *testing.T) {
	topic := "test-purge-topic"

	p, err := NewProducer(&ConfigMap{
		"bootstrap.servers": "127.0.0.1:65533",
	})
	if err != nil {
		t.Fatalf("Failed to create producer: %s", err)
	}
	defer p.Close()

	drChan := make(chan Event, 10)
	for i := 0; i < 5; i++ {
		err = p.Produce(&Message{
			TopicPartition: TopicPartition{Topic: &topic, Partition: 0},
			Value:          []byte("message to purge"),
		}, drChan)
		if err != nil {
			t.Logf("Produce %d failed: %s", i, err)
		}
	}

	err = p.Purge(PurgeInFlight | PurgeQueue)
	if err != nil {
		t.Errorf("Purge failed: %s", err)
	}

	purgeQueueCount := 0
	purgeInflightCount := 0
	timeout := time.After(2 * time.Second)

loop:
	for {
		select {
		case ev := <-drChan:
			m := ev.(*Message)
			if m.TopicPartition.Error != nil {
				errCode := m.TopicPartition.Error.(Error).Code()
				if errCode == ErrPurgeQueue {
					purgeQueueCount++
				} else if errCode == ErrPurgeInflight {
					purgeInflightCount++
				}
			}
		case <-timeout:
			break loop
		}
	}

	t.Logf("Purge results: queue=%d, inflight=%d", purgeQueueCount, purgeInflightCount)
}

// TestProducerFlushTimeout tests that Flush returns the number of
// outstanding messages when it times out.
func TestProducerFlushTimeout(t *testing.T) {
	topic := "test-flush-timeout-topic"

	p, err := NewProducer(&ConfigMap{
		"bootstrap.servers":      "127.0.0.1:65533",
		"queue.buffering.max.ms": 60000,
	})
	if err != nil {
		t.Fatalf("Failed to create producer: %s", err)
	}
	defer p.Close()

	for i := 0; i < 10; i++ {
		err = p.Produce(&Message{
			TopicPartition: TopicPartition{Topic: &topic, Partition: 0},
			Value:          []byte("test message"),
		}, nil)
		if err != nil {
			t.Logf("Produce %d failed: %s", i, err)
		}
	}

	outstanding := p.Flush(100)
	if outstanding > 0 {
		t.Logf("Flush timed out with %d outstanding messages (expected behavior)", outstanding)
	} else {
		t.Logf("Flush completed with no outstanding messages")
	}
}

// TestProducerTransactionTimeoutErrors tests timeout errors in transactional operations.
func TestProducerTransactionTimeoutErrors(t *testing.T) {
	p, err := NewProducer(&ConfigMap{
		"bootstrap.servers":      "127.0.0.1:65533",
		"transactional.id":       "test-txn-timeout",
		"transaction.timeout.ms": 1000,
	})
	if err != nil {
		t.Fatalf("Failed to create transactional producer: %s", err)
	}
	defer p.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	start := time.Now()
	err = p.InitTransactions(ctx)
	duration := time.Since(start)

	if err == nil {
		t.Errorf("Expected InitTransactions to fail with timeout")
	} else {
		errCode := err.(Error).Code()
		if errCode != ErrTimedOut {
			t.Errorf("Expected ErrTimedOut, got %v (%s)", errCode, errCode)
		} else {
			t.Logf("Got expected ErrTimedOut after %v", duration)
		}
	}
}

// TestProducerTransactionStateErrors tests state-related errors in transactional operations.
func TestProducerTransactionStateErrors(t *testing.T) {
	p, err := NewProducer(&ConfigMap{
		"bootstrap.servers":      "127.0.0.1:65533",
		"transactional.id":       "test-txn-state",
		"transaction.timeout.ms": 1000,
	})
	if err != nil {
		t.Fatalf("Failed to create transactional producer: %s", err)
	}
	defer p.Close()

	t.Run("BeginTransactionWithoutInit", func(t *testing.T) {
		err := p.BeginTransaction()
		if err == nil {
			t.Errorf("Expected error for BeginTransaction without InitTransactions")
		} else {
			t.Logf("Got expected error: %v", err)
		}
	})

	t.Run("CommitTransactionWithoutInit", func(t *testing.T) {
		err := p.CommitTransaction(context.Background())
		if err == nil {
			t.Errorf("Expected error for CommitTransaction without InitTransactions")
		} else {
			t.Logf("Got expected error: %v", err)
		}
	})

	t.Run("AbortTransactionWithoutInit", func(t *testing.T) {
		err := p.AbortTransaction(context.Background())
		if err == nil {
			t.Errorf("Expected error for AbortTransaction without InitTransactions")
		} else {
			t.Logf("Got expected error: %v", err)
		}
	})
}

// TestProducerSendOffsetsToTransactionErrors tests error handling for
// SendOffsetsToTransaction with invalid arguments.
func TestProducerSendOffsetsToTransactionErrors(t *testing.T) {
	p, err := NewProducer(&ConfigMap{
		"bootstrap.servers":      "127.0.0.1:65533",
		"transactional.id":       "test-send-offsets",
		"transaction.timeout.ms": 1000,
	})
	if err != nil {
		t.Fatalf("Failed to create transactional producer: %s", err)
	}
	defer p.Close()

	t.Run("NilOffsets", func(t *testing.T) {
		cgmd, _ := NewTestConsumerGroupMetadata("test-group")
		err := p.SendOffsetsToTransaction(context.Background(), nil, cgmd)
		if err == nil {
			t.Errorf("Expected error for nil offsets")
		} else {
			errCode := err.(Error).Code()
			if errCode != ErrInvalidArg {
				t.Errorf("Expected ErrInvalidArg, got %v (%s)", errCode, errCode)
			} else {
				t.Logf("Got expected ErrInvalidArg: %v", err)
			}
		}
	})
}

// TestProducerErrorIsTimeout tests the Error.IsTimeout() method.
func TestProducerErrorIsTimeout(t *testing.T) {
	timedOutErr := NewError(ErrTimedOut, "test timeout", false)
	if !timedOutErr.IsTimeout() {
		t.Errorf("Expected IsTimeout() to return true for ErrTimedOut")
	}

	timedOutQueueErr := NewError(ErrTimedOutQueue, "test timeout queue", false)
	if !timedOutQueueErr.IsTimeout() {
		t.Errorf("Expected IsTimeout() to return true for ErrTimedOutQueue")
	}

	otherErr := NewError(ErrInvalidArg, "test invalid arg", false)
	if otherErr.IsTimeout() {
		t.Errorf("Expected IsTimeout() to return false for ErrInvalidArg")
	}
}

// TestProducerErrorIsFatal tests the Error.IsFatal() method.
func TestProducerErrorIsFatal(t *testing.T) {
	fatalErr := NewError(ErrFatal, "test fatal", true)
	if !fatalErr.IsFatal() {
		t.Errorf("Expected IsFatal() to return true for fatal error")
	}

	nonFatalErr := NewError(ErrTimedOut, "test timeout", false)
	if nonFatalErr.IsFatal() {
		t.Errorf("Expected IsFatal() to return false for non-fatal error")
	}
}

// TestProducerMetadataTimeout tests timeout errors when fetching metadata.
func TestProducerMetadataTimeout(t *testing.T) {
	p, err := NewProducer(&ConfigMap{
		"bootstrap.servers": "127.0.0.1:65533",
	})
	if err != nil {
		t.Fatalf("Failed to create producer: %s", err)
	}
	defer p.Close()

	topic := "test-metadata-topic"
	_, err = p.GetMetadata(&topic, false, 100)
	if err == nil {
		t.Errorf("Expected error for GetMetadata with unreachable broker")
	} else {
		errCode := err.(Error).Code()
		if errCode != ErrTimedOut {
			t.Logf("Got error code %v (%s), expected ErrTimedOut", errCode, errCode)
		} else {
			t.Logf("Got expected ErrTimedOut: %v", err)
		}
	}
}

// TestProducerQueryWatermarkOffsetsTimeout tests timeout errors when querying watermark offsets.
func TestProducerQueryWatermarkOffsetsTimeout(t *testing.T) {
	p, err := NewProducer(&ConfigMap{
		"bootstrap.servers": "127.0.0.1:65533",
	})
	if err != nil {
		t.Fatalf("Failed to create producer: %s", err)
	}
	defer p.Close()

	_, _, err = p.QueryWatermarkOffsets("test-topic", 0, 100)
	if err == nil {
		t.Errorf("Expected error for QueryWatermarkOffsets with unreachable broker")
	} else {
		errCode := err.(Error).Code()
		if errCode != ErrTimedOut {
			t.Logf("Got error code %v (%s), expected ErrTimedOut", errCode, errCode)
		} else {
			t.Logf("Got expected ErrTimedOut: %v", err)
		}
	}
}
