package reasoningreplay

import (
	"sync"
	"sync/atomic"
	"testing"
)

func TestDeliveryWritesAcceptedAttemptExactlyOnce(t *testing.T) {
	var kept, discarded Delivery
	var writes atomic.Int32
	write := func() { writes.Add(1) }
	discarded.OnAccept(write)
	kept.OnAccept(write)
	if writes.Load() != 0 {
		t.Fatal("write escaped before handoff")
	}
	var group sync.WaitGroup
	for range 16 {
		group.Go(func() { kept.OnAccept(write) })
		group.Go(kept.Accept)
	}
	group.Wait()
	kept.OnAccept(write)
	if got := writes.Load(); got != 18 {
		t.Fatalf("got %d writes, want 18", got)
	}
}
