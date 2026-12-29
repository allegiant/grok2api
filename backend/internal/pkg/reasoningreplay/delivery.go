package reasoningreplay

import "sync"

// Delivery belongs to a single upstream attempt. An adapter may finish
// reading before the gateway selects the reply, or finish streaming later.
// Only the selected attempt gets accepted. A nil gate writes immediately.
type Delivery struct {
	mu       sync.Mutex
	accepted bool
	pending  []func()
}

func (d *Delivery) OnAccept(write func()) {
	if d != nil {
		d.mu.Lock()
		if !d.accepted {
			d.pending = append(d.pending, write)
			d.mu.Unlock()
			return
		}
		d.mu.Unlock()
	}
	write()
}

func (d *Delivery) Accept() {
	if d == nil {
		return
	}
	d.mu.Lock()
	d.accepted = true
	pending := d.pending
	d.pending = nil
	d.mu.Unlock()
	for _, write := range pending {
		write()
	}
}
