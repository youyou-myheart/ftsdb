package logs

import (
	"context"
	"testing"
	"time"

	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

func TestLogQLBloomPruningLRUCacheAndRetention(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemory()
	fb := storage.NewFaultBackend(mem)
	defer fb.Close()

	eng, err := Open(ctx, Options{
		Backend:    fb,
		Domain:     "logs-v2",
		ColdChunks: true,
		Retention:  5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close(ctx)

	nowNS := time.Now().UnixNano()
	// Chunk 1: old expired log chunk (20s ago) for service=auth
	if err := eng.Push(ctx, "l1", []LogStream{{
		Labels: map[string]string{"service": "auth", "level": "info"},
		Entries: []LogEntry{
			{TimestampNS: nowNS - int64(20*time.Second), Line: `{"msg":"login ok","user":"alice"}`},
		},
	}}); err != nil {
		t.Fatal(err)
	}
	ch1, err := eng.SealChunk(ctx, true)
	if err != nil || ch1 == nil {
		t.Fatal(err)
	}

	// Chunk 2: fresh log chunk for service=fos with JSON error line + health noise
	if err := eng.Push(ctx, "l2", []LogStream{{
		Labels: map[string]string{"service": "fos", "level": "error"},
		Entries: []LogEntry{
			{TimestampNS: nowNS - int64(1*time.Second), Line: `{"msg":"chunk write timeout","code":503}`},
			{TimestampNS: nowNS - int64(500*time.Millisecond), Line: `{"msg":"health check timeout ignored","code":200}`},
		},
	}}); err != nil {
		t.Fatal(err)
	}
	ch2, err := eng.SealChunk(ctx, true)
	if err != nil || ch2 == nil {
		t.Fatal(err)
	}

	// Clear chunk cache + reset fault counters to prove Bloom pruning skips non-matching chunks with 0 FStore reads!
	eng.chunkCache.Clear()
	fb.ResetCounts()
	streams, cnt, err := eng.QueryLogQL(ctx, `{service="nonexistent"} |= "timeout"`, 0, 0, 100)
	if err != nil || len(streams) != 0 || cnt != 0 {
		t.Fatalf("unexpected result for non-existent service: %+v err=%v", streams, err)
	}
	if fb.Count("ReadBlob") != 0 {
		t.Fatalf("expected 0 FStore ReadBlob calls due to LabelBloom pruning, got %d", fb.Count("ReadBlob"))
	}

	// Full LogQL with regex label selector, include/exclude/regex line filters, and | json label extraction!
	streams, cnt, err = eng.QueryLogQL(ctx, `{service="fos",level=~"err.*"} |= "timeout" != "health" |~ "code\":503" | json`, 0, 0, 100)
	if err != nil || cnt != 1 || len(streams) != 1 || streams[0].Labels["code"] != "503" {
		t.Fatalf("LogQL pipeline failed: streams=%+v cnt=%d err=%v", streams, cnt, err)
	}

	// count_over_time LogQL metric query
	_, cot, err := eng.QueryLogQL(ctx, `count_over_time({service="fos"} |= "timeout" [1m])`, 0, 0, 100)
	if err != nil || cot != 2 {
		t.Fatalf("count_over_time expected 2, got %d err=%v", cot, err)
	}

	// Retention GC removes expired ch1 (20s old > 5s TTL) and keeps fresh ch2
	trimmed, err := eng.EnforceRetention(ctx)
	if err != nil || trimmed != 1 {
		t.Fatalf("expected 1 expired log chunk trimmed, got %d err=%v", trimmed, err)
	}
	if _, err := mem.ReadBlob(ctx, ch1.Tier, ch1.BlobSeqID); err == nil {
		t.Fatalf("expected expired chunk blob to be physically deleted")
	}
}
