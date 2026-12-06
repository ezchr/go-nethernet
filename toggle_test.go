package nethernet

import "testing"

func TestFragmentTogglePreservesAccounting(t *testing.T) {
	SetFragmentProtection(false)
	defer SetFragmentProtection(true)
	c := guardedChannel(t)
	if err := c.handleMessage([]byte{2, 1}); err != nil {
		t.Fatal(err)
	}
	if c.guard.timer != nil {
		t.Fatal("disabled guard started timer")
	}
	c.clearAssembly()
	if !reserveAssembly(maxAssemblyMemory + 1) {
		t.Fatal("disabled budget still enforced")
	}
	assemblyMemory.Add(-(maxAssemblyMemory + 1))
}
