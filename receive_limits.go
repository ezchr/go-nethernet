package nethernet

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// These bounds apply before Minecraft login, decompression and anticheat checks.
// The assembled ceiling leaves room for framing around a 16 MiB Minecraft batch.
const (
	maxReceivedMessage    = 16<<20 + 64
	maxAssemblyMemory     = 128 << 20
	assemblyTimeout       = 60 * time.Second
	maxClosedPackets      = 128
	maxClosedBytes        = 2 * maxReceivedMessage
	closedPacketRetention = 5 * time.Second
)

var assemblyMemory atomic.Int64
var fragmentProtectionDisabled atomic.Bool

func SetFragmentProtection(enabled bool) { fragmentProtectionDisabled.Store(!enabled) }
func FragmentProtectionEnabled() bool    { return !fragmentProtectionDisabled.Load() }

var sizeRejections, receiveRejections, assemblyTimeouts atomic.Uint64

var errReceivedSize = errors.New("receive size limit")

// ReceiveGuardStatus returns retained assembly capacity and rejection counters.
// It does not force GC or report RSS as proof of a leak.
type ReceiveGuardStats struct {
	AssemblyBytes int64  `json:"assemblyBytes"`
	SizeRejected  uint64 `json:"sizeRejected"`
	Rejected      uint64 `json:"rejected"`
	TimedOut      uint64 `json:"timedOut"`
}

func ReceiveGuardStatus() ReceiveGuardStats {
	return ReceiveGuardStats{AssemblyBytes: assemblyMemory.Load(), SizeRejected: sizeRejections.Load(),
		Rejected: receiveRejections.Load(), TimedOut: assemblyTimeouts.Load()}
}

type receiveGuard struct {
	reserved   int64
	timer      *time.Timer
	generation uint64
	failed     bool
	abort      func(error)
	abortOnce  sync.Once
	// These fields are guarded by pendingMu instead of messageMu.
	pendingCharges []int64
	pendingBytes   int64
	readEnded      bool
}

func reserveAssembly(n int64) bool {
	for {
		used := assemblyMemory.Load()
		if FragmentProtectionEnabled() && n > maxAssemblyMemory-used {
			return false
		}
		if assemblyMemory.CompareAndSwap(used, used+n) {
			return true
		}
	}
}

func (c *dataChannel) abortReceive(err error) {
	c.guard.abortOnce.Do(func() {
		if c.guard.abort != nil {
			c.guard.abort(err)
		}
	})
}

// startAssembly starts a fixed deadline: later fragments cannot postpone it.
// messageMu is held by the caller.
func (c *dataChannel) startAssembly() {
	if !FragmentProtectionEnabled() {
		return
	}
	if !FragmentProtectionEnabled() {
		return
	}
	c.guard.generation++
	id := c.guard.generation
	c.guard.timer = time.AfterFunc(assemblyTimeout, func() { c.expireAssembly(id) })
}

func (c *dataChannel) expireAssembly(id uint64) {
	if !FragmentProtectionEnabled() {
		return
	}
	if !FragmentProtectionEnabled() {
		return
	}
	c.messageMu.Lock()
	if c.guard.timer == nil || c.guard.generation != id || c.segments == 0 {
		c.messageMu.Unlock()
		return
	}
	c.guard.failed = true
	assemblyTimeouts.Add(1)
	c.clearAssembly()
	c.messageMu.Unlock()
	c.abortReceive(errors.New("nethernet: fragmented message assembly timed out"))
}

func (c *dataChannel) stopAssemblyTimer() {
	if c.guard.timer != nil {
		c.guard.timer.Stop()
		c.guard.timer = nil
	}
}

// clearAssembly releases capacity, including buffers belonging to a failed peer.
// messageMu is held by the caller.
func (c *dataChannel) clearAssembly() {
	c.stopAssemblyTimer()
	if c.guard.reserved != 0 {
		assemblyMemory.Add(-c.guard.reserved)
	}
	c.guard.reserved = 0
	c.data = nil
	c.segments = 0
}

func (c *dataChannel) appendReceived(data []byte) error {
	if FragmentProtectionEnabled() && len(data) > maxReceivedMessage-len(c.data) {
		return fmt.Errorf("%w: assembled message exceeds %d bytes", errReceivedSize, maxReceivedMessage)
	}
	need := len(c.data) + len(data)
	if c.data == nil && c.segments == 0 {
		// The whole message, as most are: Pion hands over each one in a new slice, so it needs no copy.
		if !reserveAssembly(int64(need)) {
			return errors.New("global fragmented message memory budget exhausted")
		}
		c.guard.reserved, c.data = int64(need), data
		return nil
	}
	if need > cap(c.data) {
		// Every segment but the last is full, so the first one tells the size of the whole message.
		capacity := max(2*cap(c.data), need)
		if c.data == nil {
			capacity = need * (int(c.segments) + 1)
		}
		if FragmentProtectionEnabled() {
			capacity = min(capacity, maxReceivedMessage)
		}
		// Reserve the entire new allocation before copying: the old backing buffer
		// remains charged until its replacement is ready.
		if !reserveAssembly(int64(capacity)) {
			return errors.New("global fragmented message memory budget exhausted")
		}
		buf := make([]byte, len(c.data), capacity)
		copy(buf, c.data)
		if c.guard.reserved != 0 {
			assemblyMemory.Add(-c.guard.reserved)
		}
		c.guard.reserved = int64(capacity)
		c.data = buf
	}
	c.data = append(c.data, data...)
	return nil
}

// queueClosedPacket preserves final packets briefly while bounding unread data.
// messageMu is held; pendingMu protects the pending queue and its accounting.
func (c *dataChannel) queueClosedPacket() error {
	c.pendingMu.Lock()
	defer c.pendingMu.Unlock()
	if c.guard.readEnded || len(c.pending) >= maxClosedPackets ||
		int64(len(c.data)) > maxClosedBytes-c.guard.pendingBytes {
		return errors.New("closed connection receive queue limit reached")
	}
	c.pending = append(c.pending, c.data)
	c.guard.pendingCharges = append(c.guard.pendingCharges, c.guard.reserved)
	c.guard.pendingBytes += int64(len(c.data))
	c.guard.reserved = 0 // ownership and its charge move to pending
	c.data = nil
	return nil
}

func (c *dataChannel) discardClosedPackets() {
	c.pendingMu.Lock()
	defer c.pendingMu.Unlock()
	for _, charge := range c.guard.pendingCharges {
		assemblyMemory.Add(-charge)
	}
	c.pending = nil
	c.guard.pendingCharges = nil
	c.guard.pendingBytes = 0
}
