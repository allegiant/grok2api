package account

import "time"

// WebQuotaObservation holds a real request outcome, never a remaining count.
// A nil RetryAt means the last completed request succeeded. An elapsed RetryAt
// allows another request, but does not by itself confirm success.
type WebQuotaObservation struct {
	Mode       string
	ObservedAt time.Time
	RetryAt    *time.Time
	Estimated  bool
}

func (tier WebTier) UsesWebWeeklyPool() bool {
	return tier == WebTierSuper || tier == WebTierHeavy
}

// Basic image edits draw from image_pro. Lite shares Fast. Other resolutions
// and premium modes are outside the Basic product set.
func (c Credential) TracksWebProduct(mode string) bool {
	if c.Provider != ProviderWeb || c.WebTier.UsesWebWeeklyPool() {
		return false
	}
	switch mode {
	case "fast", QuotaModeWebImagePro, QuotaModeWebVideo720p:
		return true
	}
	return false
}
