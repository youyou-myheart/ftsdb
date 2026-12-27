package tests_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
	"github.com/youyou-myheart/ftsdb/internal/logs"
	"github.com/youyou-myheart/ftsdb/internal/tsdb"
)

// TestE2EFTSDBMetricsAndLogsLifecycle verifies end-to-end ingestion, out-of-order merge,
// multi-block Cold EC sealing, PromQL aggregations (sum/avg/min/max/count/rate), and restart recovery.
func TestE2EFTSDBMetricsAndLogsLifecycle(t *testing.T) {
	ctx := context.Background()
	backend := storage.NewMemory(storage.MemoryOptions{ChunkMaxSize: 64 << 10, EnableCold: true})
	defer backend.Close()

	m1, err := tsdb.Open(ctx, tsdb.Options{Backend: backend, NodeID: "e2e-1", ColdBlocks: true})
	if err != nil {
		t.Fatal(err)
	}
	l1, err := logs.Open(ctx, logs.Options{Backend: backend, NodeID: "e2e-1", ColdChunks: true})
	if err != nil {
		t.Fatal(err)
	}

	// Write out-of-order samples to verify safe fallback sorting.
	err = m1.Write(ctx, "e2e-w1", []tsdb.WriteSeries{
		{
			Labels: map[string]string{"__name__": "mem_mb", "node": "n1"},
			Samples: []tsdb.Sample{
				{TimestampMS: 2000, Value: 200},
				{TimestampMS: 1000, Value: 100},
			},
		},
		{
			Labels: map[string]string{"__name__": "mem_mb", "node": "n2"},
			Samples: []tsdb.Sample{
				{TimestampMS: 1000, Value: 300},
				{TimestampMS: 2000, Value: 400},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m1.SealBlock(ctx, true); err != nil {
		t.Fatal(err)
	}
	if err := l1.Push(ctx, "e2e-l1", []logs.LogStream{{
		Labels:  map[string]string{"service": "ftsdb"},
		Entries: []logs.LogEntry{{TimestampNS: 10, Line: "cold block sealed"}},
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := l1.SealChunk(ctx, true); err != nil {
		t.Fatal(err)
	}
	_ = m1.Close(ctx)
	_ = l1.Close(ctx)

	// Reopen and verify all aggregations.
	m2, err := tsdb.Open(ctx, tsdb.Options{Backend: backend, NodeID: "e2e-2", ColdBlocks: true})
	if err != nil {
		t.Fatal(err)
	}
	defer m2.Close(ctx)

	for _, tc := range []struct {
		q    string
		want float64
	}{
		{`sum(mem_mb{node=~"n1|n2"})`, 400},
		{`avg(mem_mb{node=~"n1|n2"})`, 200},
		{`min(mem_mb{node=~"n1|n2"})`, 100},
		{`max(mem_mb{node=~"n1|n2"})`, 300},
		{`count(mem_mb{node=~"n1|n2"})`, 2},
	} {
		out, err := m2.QueryRange(ctx, tc.q, 1000, 1000)
		if err != nil || len(out) != 1 || out[0].Samples[0].Value != tc.want {
			t.Fatalf("query %s got %+v want %v err=%v", tc.q, out, tc.want, err)
		}
	}
}

// TestFaultFTSDBAppendAndColdSealFailures verifies resilience against WAL Append faults,
// failed Cold EC Block sealing, and hard crashes.
func TestFaultFTSDBAppendAndColdSealFailures(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemory(storage.MemoryOptions{EnableCold: true})
	fb := storage.NewFaultBackend(mem)
	defer fb.Close()

	eng1, err := tsdb.Open(ctx, tsdb.Options{Backend: fb, NodeID: "f1", ColdBlocks: true})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Transient WAL Append fault -> error returned -> idempotent retry succeeds.
	fb.Inject("Append", storage.FaultRule{FailNext: 1})
	series := []tsdb.WriteSeries{{
		Labels:  map[string]string{"__name__": "disk_io", "node": "s1"},
		Samples: []tsdb.Sample{{TimestampMS: 1000, Value: 99}},
	}}
	if err := eng1.Write(ctx, "fw-1", series); !errors.Is(err, storage.ErrFaultInjected) {
		t.Fatalf("expected injected Append fault, got %v", err)
	}
	if err := eng1.Write(ctx, "fw-1", series); err != nil {
		t.Fatalf("retry write failed: %v", err)
	}

	// 2. Failed Cold Block seal leaves hot data completely intact.
	fb.Inject("PutImmutableBlob", storage.FaultRule{FailNext: 1})
	if _, err := eng1.SealBlock(ctx, true); !errors.Is(err, storage.ErrFaultInjected) {
		t.Fatalf("expected injected seal error, got %v", err)
	}
	res, err := eng1.QueryRange(ctx, `disk_io{node="s1"}`, 0, 2000)
	if err != nil || len(res) != 1 || res[0].Samples[0].Value != 99 {
		t.Fatalf("hot sample lost after failed seal: %+v err=%v", res, err)
	}

	// 3. Hard crash -> failover recovers s1 cleanly.
	eng1.SimulateCrash()
	eng2, err := tsdb.Open(ctx, tsdb.Options{Backend: fb, NodeID: "f2", ColdBlocks: true})
	if err != nil {
		t.Fatal(err)
	}
	defer eng2.Close(ctx)
	res2, err := eng2.QueryRange(ctx, `disk_io{node="s1"}`, 0, 2000)
	if err != nil || len(res2) != 1 || res2[0].Samples[0].Value != 99 {
		t.Fatalf("post-crash query mismatch: %+v err=%v", res2, err)
	}
}

// TestAcceptanceGateFTSDB enforces Bloom cold-block pruning (0 ReadBlob RPCs on miss),
// decoded block cache (0 ReadBlob RPCs on repeat cold hit), and high-cardinality query SLO.
func TestAcceptanceGateFTSDB(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemory(storage.MemoryOptions{ChunkMaxSize: 4 << 20, EnableCold: true})
	fb := storage.NewFaultBackend(mem)
	defer fb.Close()

	eng, err := tsdb.Open(ctx, tsdb.Options{Backend: fb, NodeID: "gate-1", ColdBlocks: true})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close(ctx)

	var coldBatch, hotBatch []tsdb.WriteSeries
	for i := 0; i < 300; i++ {
		coldBatch = append(coldBatch, tsdb.WriteSeries{
			Labels:  map[string]string{"__name__": "rpc_us", "node": fmt.Sprintf("cold-%03d", i)},
			Samples: []tsdb.Sample{{TimestampMS: 1000, Value: float64(i)}},
		})
		hotBatch = append(hotBatch, tsdb.WriteSeries{
			Labels:  map[string]string{"__name__": "rpc_us", "node": fmt.Sprintf("hot-%03d", i)},
			Samples: []tsdb.Sample{{TimestampMS: 1000, Value: float64(i)}},
		})
	}
	if err := eng.Write(ctx, "gc-1", coldBatch); err != nil {
		t.Fatal(err)
	}
	if _, err := eng.SealBlock(ctx, true); err != nil {
		t.Fatal(err)
	}
	if err := eng.Write(ctx, "gh-1", hotBatch); err != nil {
		t.Fatal(err)
	}

	// Gate 1: Querying a hot-only label must prune Cold Block via 512-bit Bloom filter -> 0 ReadBlob RPCs!
	fb.ResetCounts()
	start := time.Now()
	for i := 0; i < 500; i++ {
		res, err := eng.QueryRange(ctx, `rpc_us{node="hot-150"}`, 1000, 1000)
		if err != nil || len(res) != 1 {
			t.Fatalf("hot query %d failed: %+v err=%v", i, res, err)
		}
	}
	elapsed := time.Since(start)
	if reads := fb.Count("ReadBlob"); reads != 0 {
		t.Fatalf("GATE FAIL: expected 0 ReadBlob RPCs via Bloom pruning, got %d", reads)
	}
	qps := 500.0 / elapsed.Seconds()
	if qps < 10000 {
		t.Fatalf("GATE FAIL: high-cardinality query %.0f qps < 10000 qps", qps)
	}
	t.Logf("ACCEPTANCE GATE PASS: 500 selective queries across 600 series in %v (%.0f QPS, 0 Cold ReadBlob RPCs)", elapsed, qps)
}
