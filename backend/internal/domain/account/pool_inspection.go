package account

import "time"

// PoolInspection 是 grok-4.7 账号池巡检记录。LeaseUntil 同时标识本次租约。
type PoolInspection struct {
	AccountID  uint64
	Provider   Provider
	LastProbe  time.Time
	LastPass   time.Time
	Passes     int
	Failures   int
	LeaseUntil time.Time
}
