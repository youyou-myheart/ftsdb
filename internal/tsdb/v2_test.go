package tsdb

import (
	"context"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

func TestFTS2GorillaCompressionSelectiveRangeReadAndCompaction(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemory()
	defer mem.Close()

	eng, err := Open(ctx, Options{
		Backend:    mem,
		Domain:     "fts2-test",
		ColdBlocks: true,
		Retention:  10 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close(ctx)

	now := time.Now().UnixMilli()
	// Write 60 series with 120 samples each (>32 KiB block to exercise selective FTS2 Range-Read!)
	var batch []WriteSeries
	for s := 0; s < 60; s++ {
		samples := make([]Sample, 120)
		for i := 0; i < 120; i++ {
			samples[i] = Sample{TimestampMS: now - 5000 + int64(i*10), Value: 100.0 + float64(s) + float64(i)*0.25}
		}
		batch = append(batch, WriteSeries{
			Labels:  map[string]string{"__name__": "cpu_usage", "host": fmt.Sprintf("h-%02d", s), "zone": fmt.Sprintf("z%d", s%2)},
			Samples: samples,
		})
	}
	if err := eng.Write(ctx, "w1", batch); err != nil {
		t.Fatal(err)
	}
	blk1, err := eng.SealBlock(ctx, true)
	if err != nil || blk1 == nil {
		t.Fatalf("seal1 failed: %v", err)
	}

	// Evict cache and verify selective FTS2 Range-Read retrieves exact Gorilla-decoded values!
	eng.blkCache.Clear()
	res, err := eng.QueryRange(ctx, `cpu_usage{host="h-07"}`, now-6000, now+1000)
	if err != nil || len(res) != 1 || len(res[0].Samples) != 120 {
		t.Fatalf("FTS2 selective range read failed: len=%d err=%v", len(res), err)
	}
	if math.Abs(res[0].Samples[119].Value-(107.0+119*0.25)) > 1e-9 {
		t.Fatalf("gorilla precision mismatch: got %v", res[0].Samples[119].Value)
	}

	// Seal a second block, then CompactBlocks into Level 2
	if err := eng.Write(ctx, "w2", []WriteSeries{{
		Labels:  map[string]string{"__name__": "cpu_usage", "host": "h-07", "zone": "z1"},
		Samples: []Sample{{TimestampMS: now + 50, Value: 250.0}},
	}}); err != nil {
		t.Fatal(err)
	}
	blk2, err := eng.SealBlock(ctx, true)
	if err != nil || blk2 == nil {
		t.Fatal(err)
	}
	compacted, err := eng.CompactBlocks(ctx, 4, true)
	if err != nil || compacted == nil || compacted.Level != 2 || len(eng.Blocks()) != 1 {
		t.Fatalf("compaction failed: compacted=%+v blocks=%d err=%v", compacted, len(eng.Blocks()), err)
	}
	// Old block blobs physically deleted
	if _, err := mem.ReadBlob(ctx, blk1.Tier, blk1.BlobSeqID); err == nil {
		t.Fatalf("expected old compacted block1 to be deleted")
	}
	// Querying across compacted block still has 121 samples!
	res2, err := eng.QueryRange(ctx, `cpu_usage{host="h-07"}`, now-6000, now+1000)
	if err != nil || len(res2) != 1 || len(res2[0].Samples) != 121 {
		t.Fatalf("compacted query mismatch: %+v err=%v", res2, err)
	}
}

func TestExtendedPromQLRemoteWriteAndShardedEngine(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemory()
	defer mem.Close()

	// 4-shard horizontal TSDB cluster!
	sharded, err := OpenSharded(ctx, 4, Options{
		Backend:    mem,
		Domain:     "sharded-ts",
		ColdBlocks: true,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer sharded.Close(ctx)

	// Ingest via native Snappy + Protobuf Prometheus Remote Write wire codec!
	rwSeries := []WriteSeries{
		{Labels: map[string]string{"__name__": "http_err", "zone": "us", "node": "n1"}, Samples: []Sample{{1000, 2}, {2000, 4}}},
		{Labels: map[string]string{"__name__": "http_err", "zone": "us", "node": "n2"}, Samples: []Sample{{1000, 3}, {2000, 6}}},
		{Labels: map[string]string{"__name__": "http_err", "zone": "eu", "node": "n3"}, Samples: []Sample{{1000, 1}, {2000, 2}}},
		{Labels: map[string]string{"__name__": "http_req", "zone": "us", "node": "n1"}, Samples: []Sample{{1000, 20}, {2000, 40}}},
		{Labels: map[string]string{"__name__": "http_req", "zone": "us", "node": "n2"}, Samples: []Sample{{1000, 30}, {2000, 60}}},
		{Labels: map[string]string{"__name__": "http_req", "zone": "eu", "node": "n3"}, Samples: []Sample{{1000, 10}, {2000, 20}}},
	}
	wire := EncodePrometheusRemoteWrite(rwSeries)
	decoded, err := DecodePrometheusRemoteWrite(wire, true)
	if err != nil || len(decoded) != 6 {
		t.Fatalf("Prometheus Remote Write decode failed: len=%d err=%v", len(decoded), err)
	}
	if err := sharded.Write(ctx, "rw-1", decoded); err != nil {
		t.Fatal(err)
	}

	// 1. sum by (zone) across 4 shards
	byZone, err := sharded.QueryRangeWithStep(ctx, `sum by (zone) (http_err)`, 0, 5000, 0)
	if err != nil || len(byZone) != 2 {
		t.Fatalf("sum by (zone) failed: %+v err=%v", byZone, err)
	}
	// eu: 1, 2; us: 5, 10
	if byZone[0].Labels["zone"] != "eu" || byZone[0].Samples[1].Value != 2 || byZone[1].Samples[1].Value != 10 {
		t.Fatalf("unexpected sum by (zone) values: %+v", byZone)
	}

	// 2. Binary arithmetic error rate: sum by (zone) (http_err) / sum by (zone) (http_req) * 100 -> 10%
	errPct, err := sharded.QueryRangeWithStep(ctx, `sum by (zone) (http_err) / sum by (zone) (http_req) * 100`, 0, 5000, 0)
	if err != nil || len(errPct) != 2 || math.Abs(errPct[0].Samples[0].Value-10.0) > 1e-6 {
		t.Fatalf("binary arithmetic failed: %+v err=%v", errPct, err)
	}

	// 3. quantile + irate + increase + step alignment + Grafana label discovery
	q95, err := sharded.QueryRangeWithStep(ctx, `quantile(0.5, http_err)`, 0, 5000, 1000)
	if err != nil || len(q95) != 1 {
		t.Fatalf("quantile failed: %+v err=%v", q95, err)
	}
	inc, err := sharded.QueryRangeWithStep(ctx, `increase(http_req{node="n1"}[1m])`, 0, 5000, 0)
	if err != nil || len(inc) != 1 || inc[0].Samples[0].Value != 20 {
		t.Fatalf("increase failed: %+v err=%v", inc, err)
	}
	names, err := sharded.LabelNames(ctx)
	if err != nil || len(names) < 3 {
		t.Fatalf("LabelNames failed: %v err=%v", names, err)
	}
	zones, err := sharded.LabelValues(ctx, "zone")
	if err != nil || len(zones) != 2 {
		t.Fatalf("LabelValues failed: %v err=%v", zones, err)
	}
}
