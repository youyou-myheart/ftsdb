package tsdb_test

import (
	"context"
	"math"
	"testing"

	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
	"github.com/youyou-myheart/ftsdb/internal/logs"
	"github.com/youyou-myheart/ftsdb/internal/tsdb"
)

func TestTSDBCodecPromQLColdECSealAndCrashRecovery(t *testing.T) {
	ctx := context.Background()
	backend := storage.NewMemory(storage.MemoryOptions{ChunkMaxSize: 8192, EnableCold: true})
	defer backend.Close()

	eng1, err := tsdb.Open(ctx, tsdb.Options{Backend: backend, NodeID: "n1", ColdBlocks: true})
	if err != nil {
		t.Fatalf("Open eng1: %v", err)
	}

	// Write historical window [1000..3000] across 2 nodes.
	err = eng1.Write(ctx, "w1", []tsdb.WriteSeries{
		{
			Labels: map[string]string{"__name__": "fstore_iops", "node": "fs1", "role": "fserver"},
			Samples: []tsdb.Sample{
				{TimestampMS: 1000, Value: 100},
				{TimestampMS: 2000, Value: 150},
				{TimestampMS: 3000, Value: 220},
			},
		},
		{
			Labels: map[string]string{"__name__": "fstore_iops", "node": "fs2", "role": "fserver"},
			Samples: []tsdb.Sample{
				{TimestampMS: 1000, Value: 200},
				{TimestampMS: 2000, Value: 250},
				{TimestampMS: 3000, Value: 380},
			},
		},
	})
	if err != nil {
		t.Fatalf("Write w1: %v", err)
	}

	// Seal historical window into compressed FTS1 Block in Cold RS EC Space!
	blk, err := eng1.SealBlock(ctx, true)
	if err != nil || blk == nil || blk.Tier != storage.TierCold {
		t.Fatalf("SealBlock failed: blk=%+v err=%v", blk, err)
	}

	// Write live hot window [4000..5000] after seal, then crash!
	err = eng1.Write(ctx, "w2", []tsdb.WriteSeries{
		{
			Labels: map[string]string{"__name__": "fstore_iops", "node": "fs1", "role": "fserver"},
			Samples: []tsdb.Sample{
				{TimestampMS: 4000, Value: 300},
				{TimestampMS: 5000, Value: 500},
			},
		},
	})
	if err != nil {
		t.Fatalf("Write w2: %v", err)
	}
	eng1.SimulateCrash()

	// Failover to eng2 and query seamlessly across Cold EC Block + Hot Head!
	eng2, err := tsdb.Open(ctx, tsdb.Options{Backend: backend, NodeID: "n2", ColdBlocks: true})
	if err != nil {
		t.Fatalf("Open eng2 failover: %v", err)
	}
	defer eng2.Close(ctx)

	// 1. Regex + equality matcher across Cold+Hot.
	res, err := eng2.QueryRange(ctx, `fstore_iops{node=~"fs1|fs2",node!="fs2"}`, 1000, 5000)
	if err != nil || len(res) != 1 || len(res[0].Samples) != 5 {
		t.Fatalf("expected 1 series x 5 samples, got %+v err=%v", res, err)
	}

	// 2. sum() aggregation across fs1 + fs2 at t=1000 (100+200=300) and t=3000 (220+380=600).
	sumRes, err := eng2.QueryRange(ctx, `sum(fstore_iops{role="fserver"})`, 1000, 3000)
	if err != nil || len(sumRes) != 1 || len(sumRes[0].Samples) != 3 {
		t.Fatalf("sum query failed: %+v err=%v", sumRes, err)
	}
	if sumRes[0].Samples[0].Value != 300 || sumRes[0].Samples[2].Value != 600 {
		t.Fatalf("unexpected sum values: %+v", sumRes[0].Samples)
	}

	// 3. rate() over fs1 [1000..5000]: (500-100) / 4s = 100/s.
	rateRes, err := eng2.QueryRange(ctx, `rate(fstore_iops{node="fs1"}[4s])`, 1000, 5000)
	if err != nil || len(rateRes) != 1 || math.Abs(rateRes[0].Samples[0].Value-100.0) > 0.001 {
		t.Fatalf("rate query failed: %+v err=%v", rateRes, err)
	}
}

func TestLogsEnginePushSealColdAndQuery(t *testing.T) {
	ctx := context.Background()
	backend := storage.NewMemory(storage.MemoryOptions{EnableCold: true})
	defer backend.Close()

	l1, err := logs.Open(ctx, logs.Options{Backend: backend, NodeID: "n1", ColdChunks: true})
	if err != nil {
		t.Fatal(err)
	}
	err = l1.Push(ctx, "lp1", []logs.LogStream{{
		Labels: map[string]string{"service": "fmeta", "level": "error"},
		Entries: []logs.LogEntry{
			{TimestampNS: 100, Line: "raft lease timeout on shard 7"},
			{TimestampNS: 200, Line: "healthz ok"},
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
	ch, err := l1.SealChunk(ctx, true)
	if err != nil || ch == nil || ch.Tier != storage.TierCold {
		t.Fatalf("SealChunk: %+v err=%v", ch, err)
	}
	err = l1.Push(ctx, "lp2", []logs.LogStream{{
		Labels: map[string]string{"service": "fmeta", "level": "error"},
		Entries: []logs.LogEntry{
			{TimestampNS: 300, Line: "recovered lease timeout after campaign"},
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
	l1.SimulateCrash()

	l2, err := logs.Open(ctx, logs.Options{Backend: backend, NodeID: "n2", ColdChunks: true})
	if err != nil {
		t.Fatal(err)
	}
	defer l2.Close(ctx)

	out, err := l2.Query(ctx, map[string]string{"service": "fmeta"}, "timeout", 50, 400, 10)
	if err != nil || len(out) != 1 || len(out[0].Entries) != 2 {
		t.Fatalf("expected 2 matching log lines across cold+hot, got %+v err=%v", out, err)
	}
}
