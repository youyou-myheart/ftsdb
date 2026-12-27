package tsdb_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
	"github.com/youyou-myheart/ftsdb/internal/tsdb"
)

func BenchmarkTSDBWriteMonotonic(b *testing.B) {
	ctx := context.Background()
	backend := storage.NewMemory(storage.MemoryOptions{ChunkMaxSize: 4 << 20, EnableCold: true})
	defer backend.Close()
	eng, err := tsdb.Open(ctx, tsdb.Options{Backend: backend, NodeID: "bench-ts1", ColdBlocks: true})
	if err != nil {
		b.Fatal(err)
	}
	defer eng.Close(ctx)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ts := int64(1000 + i*100)
		series := []tsdb.WriteSeries{{
			Labels:  map[string]string{"__name__": "cpu_usage", "host": fmt.Sprintf("node-%03d", i%50), "env": "prod"},
			Samples: []tsdb.Sample{{TimestampMS: ts, Value: float64(i % 100)}},
		}}
		if err := eng.Write(ctx, fmt.Sprintf("w-%d", i), series); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkTSDBQueryHighCardinality(b *testing.B) {
	ctx := context.Background()
	backend := storage.NewMemory(storage.MemoryOptions{ChunkMaxSize: 4 << 20, EnableCold: true})
	defer backend.Close()
	eng, err := tsdb.Open(ctx, tsdb.Options{Backend: backend, NodeID: "bench-ts2", ColdBlocks: true})
	if err != nil {
		b.Fatal(err)
	}
	defer eng.Close(ctx)

	// Populate 1,000 distinct series (500 sealed into Cold Block + 500 live in Hot Head).
	var batch []tsdb.WriteSeries
	for i := 0; i < 1000; i++ {
		batch = append(batch, tsdb.WriteSeries{
			Labels: map[string]string{
				"__name__": "fstore_latency_us",
				"node":     fmt.Sprintf("fs-%04d", i),
				"zone":     fmt.Sprintf("az-%d", i%4),
			},
			Samples: []tsdb.Sample{
				{TimestampMS: 1000, Value: float64(100 + i)},
				{TimestampMS: 2000, Value: float64(120 + i)},
			},
		})
	}
	if err := eng.Write(ctx, "seed-cold", batch[:500]); err != nil {
		b.Fatal(err)
	}
	if _, err := eng.SealBlock(ctx, true); err != nil {
		b.Fatal(err)
	}
	if err := eng.Write(ctx, "seed-hot", batch[500:]); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		// Selective lookup matching 1 hot series out of 1,000!
		res, err := eng.QueryRange(ctx, `fstore_latency_us{node="fs-0777"}`, 1000, 2000)
		if err != nil || len(res) != 1 {
			b.Fatalf("query got %d err=%v", len(res), err)
		}
	}
}

func BenchmarkTSDBQueryColdBlock(b *testing.B) {
	ctx := context.Background()
	backend := storage.NewMemory(storage.MemoryOptions{ChunkMaxSize: 4 << 20, EnableCold: true})
	defer backend.Close()
	eng, err := tsdb.Open(ctx, tsdb.Options{Backend: backend, NodeID: "bench-ts3", ColdBlocks: true})
	if err != nil {
		b.Fatal(err)
	}
	defer eng.Close(ctx)

	var batch []tsdb.WriteSeries
	for i := 0; i < 200; i++ {
		samples := make([]tsdb.Sample, 20)
		for j := range samples {
			samples[j] = tsdb.Sample{TimestampMS: int64(1000 + j*1000), Value: float64(i + j)}
		}
		batch = append(batch, tsdb.WriteSeries{
			Labels:  map[string]string{"__name__": "disk_bw", "node": fmt.Sprintf("fs-%03d", i)},
			Samples: samples,
		})
	}
	if err := eng.Write(ctx, "seed-c", batch); err != nil {
		b.Fatal(err)
	}
	if _, err := eng.SealBlock(ctx, true); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := eng.QueryRange(ctx, `disk_bw{node="fs-042"}`, 1000, 20000)
		if err != nil || len(res) != 1 {
			b.Fatalf("cold query got %d err=%v", len(res), err)
		}
	}
}
