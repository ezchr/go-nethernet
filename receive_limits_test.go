package nethernet

import (
	"bytes"
	"sync/atomic"
	"testing"
)

func guardedChannel(t *testing.T) *dataChannel {
	t.Helper()
	c := &dataChannel{message: &message{}, packets: make(chan []byte), close: make(chan struct{}), readDone: make(chan struct{})}
	t.Cleanup(func() {
		c.stop()
		c.discardClosedPackets()
	})
	return c
}

func TestReceiveGuardNormalFragments(t *testing.T) {
	before := assemblyMemory.Load()
	c := guardedChannel(t)
	if err := c.handleMessage([]byte{1, 'a'}); err != nil {
		t.Fatal(err)
	}
	got := make(chan []byte, 1)
	go func() { got <- <-c.packets }()
	if err := c.handleMessage([]byte{0, 'b'}); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(<-got, []byte("ab")) {
		t.Fatal("valid fragments changed")
	}
	if assemblyMemory.Load() != before {
		t.Fatal("completed message retains its allocation charge")
	}
}

func TestReceiveGuardWrongSequenceReleasesMemory(t *testing.T) {
	before := assemblyMemory.Load()
	c := guardedChannel(t)
	if err := c.handleMessage([]byte{3, 'a'}); err != nil {
		t.Fatal(err)
	}
	if err := c.handleMessage([]byte{1, 'b'}); err == nil {
		t.Fatal("invalid countdown accepted")
	}
	if c.data != nil || c.guard.timer != nil || assemblyMemory.Load() != before {
		t.Fatal("rejection retained an assembly")
	}
}

func TestReceiveGuardFixedDeadline(t *testing.T) {
	c := guardedChannel(t)
	var aborted atomic.Int32
	c.guard.abort = func(error) { aborted.Add(1) }
	if err := c.handleMessage([]byte{3, 'a'}); err != nil {
		t.Fatal(err)
	}
	timer, generation := c.guard.timer, c.guard.generation
	if err := c.handleMessage([]byte{2, 'b'}); err != nil {
		t.Fatal(err)
	}
	if c.guard.timer != timer || c.guard.generation != generation {
		t.Fatal("later fragment refreshed the deadline")
	}
	c.expireAssembly(generation)
	if aborted.Load() != 1 || c.data != nil {
		t.Fatal("expired assembly was not closed and released")
	}
	c.expireAssembly(generation)
	if aborted.Load() != 1 {
		t.Fatal("duplicate timeout callback")
	}
}

func TestReceiveGuardOldTimerCannotExpireNewMessage(t *testing.T) {
	c := guardedChannel(t)
	if err := c.handleMessage([]byte{1, 'a'}); err != nil {
		t.Fatal(err)
	}
	old := c.guard.generation
	go func() { <-c.packets }()
	if err := c.handleMessage([]byte{0, 'b'}); err != nil {
		t.Fatal(err)
	}
	if err := c.handleMessage([]byte{1, 'c'}); err != nil {
		t.Fatal(err)
	}
	c.expireAssembly(old)
	if c.guard.failed || len(c.data) != 1 {
		t.Fatal("old timer invalidated a later message")
	}
}

func TestReceiveGuardRejectsOversizeBeforeAppend(t *testing.T) {
	c := guardedChannel(t)
	if err := c.handleMessage(make([]byte, maxMessageSize+2)); err == nil {
		t.Fatal("oversized segment accepted")
	}
	if c.data != nil {
		t.Fatal("oversized segment allocated assembly storage")
	}
	d := guardedChannel(t)
	d.data = make([]byte, maxReceivedMessage-1)
	if err := d.appendReceived([]byte{1, 2}); err == nil {
		t.Fatal("oversized assembled message accepted")
	}
}

func TestReceiveGuardGlobalBudget(t *testing.T) {
	before := assemblyMemory.Load()
	if !reserveAssembly(maxAssemblyMemory - before) {
		t.Fatal("could not reserve budget for test")
	}
	defer assemblyMemory.Add(-(maxAssemblyMemory - before))
	c := guardedChannel(t)
	if err := c.handleMessage([]byte{1, 'a'}); err == nil {
		t.Fatal("global budget bypassed")
	}
	if c.data != nil {
		t.Fatal("allocation happened before budget check")
	}
}

func TestReceiveGuardCloseReleasesPartialAndBoundsPending(t *testing.T) {
	before := assemblyMemory.Load()
	c := guardedChannel(t)
	if err := c.handleMessage([]byte{1, 'a'}); err != nil {
		t.Fatal(err)
	}
	c.stop()
	if assemblyMemory.Load() != before {
		t.Fatal("disconnect kept a partial assembly")
	}
	for range maxClosedPackets {
		if err := c.handleMessage([]byte{0, 'b'}); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.handleMessage([]byte{0, 'c'}); err == nil {
		t.Fatal("closed queue grew without a bound")
	}
	c.discardClosedPackets()
	if assemblyMemory.Load() != before {
		t.Fatal("closed packets kept their budget after discard")
	}
}

func TestReceiveGuardPendingDeliveryReleasesCharge(t *testing.T) {
	before := assemblyMemory.Load()
	c := guardedChannel(t)
	c.stop()
	if err := c.handleMessage([]byte{0, 'x'}); err != nil {
		t.Fatal(err)
	}
	if pk, ok := c.takePending(); !ok || string(pk) != "x" {
		t.Fatal("final message lost")
	}
	if assemblyMemory.Load() != before {
		t.Fatal("delivered final message kept a memory charge")
	}
}
