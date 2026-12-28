package account

import "time"

// Availability is a point-in-time decision for normal traffic. Until may
// be a probe time, not a promise that the account will recover then.
type Availability struct {
	Available bool       `json:"available"`
	Reason    string     `json:"reason,omitempty"`
	Until     *time.Time `json:"until,omitempty"`
}
