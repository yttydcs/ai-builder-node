package platform

import (
	"runtime"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"
)

const maximumSettingsVersion int64 = 1<<53 - 1

type MachineResources struct {
	CPUModel             string    `json:"cpuModel,omitempty"`
	LogicalCPUCount      int       `json:"logicalCpuCount,omitempty"`
	TotalMemoryBytes     *uint64   `json:"totalMemoryBytes,omitempty"`
	AvailableMemoryBytes *uint64   `json:"availableMemoryBytes,omitempty"`
	SampledAt            time.Time `json:"sampledAt"`
}

type resourceCollector struct {
	mu      sync.Mutex
	model   string
	logical int
	last    MachineResources
	now     func() time.Time
	memory  func() (uint64, uint64, error)
}

func newResourceCollector() *resourceCollector {
	model, _ := readCPUModel()
	model = strings.TrimSpace(model)
	if !utf8.ValidString(model) || utf8.RuneCountInString(model) > 256 || strings.IndexFunc(model, unicode.IsControl) >= 0 {
		model = ""
	}
	return &resourceCollector{model: model, logical: runtime.NumCPU(), now: time.Now, memory: readSystemMemory}
}

func (c *resourceCollector) snapshot() MachineResources {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now().UTC()
	if !c.last.SampledAt.IsZero() && now.Sub(c.last.SampledAt) >= 0 && now.Sub(c.last.SampledAt) < 5*time.Second {
		return c.last
	}
	next := MachineResources{CPUModel: c.model, LogicalCPUCount: c.logical, SampledAt: now}
	if total, available, err := c.memory(); err == nil && total > 0 && total <= uint64(maximumSettingsVersion) && available <= total {
		next.TotalMemoryBytes, next.AvailableMemoryBytes = &total, &available
	}
	c.last = next
	return next
}
