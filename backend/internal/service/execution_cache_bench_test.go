package service

import (
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/caiflower/dagflow/internal/dao/model"
)

func makeBenchKeys(n int, prefix string) []string {
	keys := make([]string, n)
	for i := range n {
		keys[i] = fmt.Sprintf("%s_%06d", prefix, i)
	}
	return keys
}

func makeBenchRecord(id string) *model.ExecutionRecord {
	return &model.ExecutionRecord{
		ID:       id,
		FlowID:   "flow_bench_1",
		FlowName: "Benchmark Flow",
		TaskID:   "task_" + id,
	}
}

// BenchmarkExecutionCache_RecordReadHeavy benchmarks concurrent read-heavy execution record lookups.
func BenchmarkExecutionCache_RecordReadHeavy(b *testing.B) {
	const keyCount = 10000
	keys := makeBenchKeys(keyCount, "exec")
	cache := newExecutionCache()
	for _, k := range keys {
		cache.setRecord(makeBenchRecord(k))
	}
	cache.records.CleanUp()

	var counter atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		idx := (counter.Add(1) - 1) * 997
		for pb.Next() {
			k := keys[idx%keyCount]
			idx++
			_, _ = cache.getRecord(k)
		}
	})
}

// BenchmarkExecutionCache_RecordMixed90R10W benchmarks concurrent 90% read / 10% write record workloads.
func BenchmarkExecutionCache_RecordMixed90R10W(b *testing.B) {
	const keyCount = 10000
	keys := makeBenchKeys(keyCount, "exec")
	recs := make([]*model.ExecutionRecord, keyCount)
	cache := newExecutionCache()
	for i, k := range keys {
		recs[i] = makeBenchRecord(k)
		cache.setRecord(recs[i])
	}
	cache.records.CleanUp()

	var counter atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		idx := (counter.Add(1) - 1) * 997
		for pb.Next() {
			pos := idx % keyCount
			idx++
			if pos%10 == 0 {
				cache.setRecord(recs[pos])
			} else {
				_, _ = cache.getRecord(keys[pos])
			}
		}
	})
}
