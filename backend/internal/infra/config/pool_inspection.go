package config

import (
	"errors"
	"fmt"

	settingsdomain "github.com/chenyme/grok2api/backend/internal/domain/settings"
)

type PoolInspectionConfig = settingsdomain.PoolInspectionConfig

// DefaultPoolInspectionConfig 默认不开启需要额外上游请求的主动巡检。
func DefaultPoolInspectionConfig() PoolInspectionConfig {
	return PoolInspectionConfig{
		IdleConcurrency: 5, LowConcurrency: 3, NormalConcurrency: 1,
		LowLoad: 3, HighLoad: 10,
		TargetPercent: 30, LowPercent: 10,
		ExcellentHours: 48, HealthyHours: 24, SuspectHours: 2,
		DailyBudget: 1200, TickSeconds: 15,
	}
}

func validatePoolInspectionConfig(c PoolInspectionConfig, continuationCheck string) error {
	if c.Enabled && continuationCheck != "verify" && continuationCheck != "cooldown" {
		return errors.New("启用 poolInspection 需要将 continuationCheck 设为 verify 或 cooldown")
	}
	for _, field := range []struct {
		name            string
		value, min, max int
	}{
		{"idleConcurrency", c.IdleConcurrency, 1, 32},
		{"lowConcurrency", c.LowConcurrency, 1, 32},
		{"normalConcurrency", c.NormalConcurrency, 1, 32},
		{"lowLoad", c.LowLoad, 1, 100000},
		{"highLoad", c.HighLoad, 1, 100000},
		{"targetPercent", c.TargetPercent, 1, 100},
		{"lowPercent", c.LowPercent, 1, 100},
		{"excellentHours", c.ExcellentHours, 1, 720},
		{"healthyHours", c.HealthyHours, 1, 720},
		{"suspectHours", c.SuspectHours, 1, 720},
		{"dailyBudget", c.DailyBudget, 1, 100000},
		{"tickSeconds", c.TickSeconds, 5, 3600},
	} {
		if field.value < field.min || field.value > field.max {
			return fmt.Errorf("poolInspection.%s 必须在 %d 到 %d 之间", field.name, field.min, field.max)
		}
	}
	switch {
	case c.IdleConcurrency < c.LowConcurrency || c.LowConcurrency < c.NormalConcurrency:
		return errors.New("poolInspection 并发数必须满足 idleConcurrency ≥ lowConcurrency ≥ normalConcurrency")
	case c.LowLoad >= c.HighLoad:
		return errors.New("poolInspection.lowLoad 必须小于 highLoad")
	case c.LowPercent >= c.TargetPercent:
		return errors.New("poolInspection.lowPercent 必须小于 targetPercent")
	case c.ExcellentHours < c.HealthyHours || c.HealthyHours < c.SuspectHours:
		return errors.New("poolInspection 复查周期必须满足 excellentHours ≥ healthyHours ≥ suspectHours")
	}
	return nil
}
