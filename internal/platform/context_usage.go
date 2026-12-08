package platform

import "math"

func copyUsageCount(dst map[string]any, field string, src map[string]any, keys ...string) int64 {
	for _, key := range keys {
		value, ok := src[key].(float64)
		if ok && value >= 0 && value < 1<<63 && math.Trunc(value) == value {
			count := int64(value)
			dst[field] = count
			return count
		}
	}
	return 0
}
