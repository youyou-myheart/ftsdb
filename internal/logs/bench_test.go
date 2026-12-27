package logs

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

func BenchmarkLogsQueryBloomAndCache(b *testing.B) {
	ctx := context.Background()
	mem := storage.NewMemory()
	defer mem.Close()
	eng, err := Open(ctx, Options{Backend: mem, Domain: "logs-bench", ColdChunks: true})
	if err != nil {
		b.Fatal(err)
	}
	defer eng.Close(ctx)

	now := time.Now().UnixNano()
	for c := 0; c < 10; c++ {
		var entries []LogEntry
		for i := 0; i < 50; i++ {
			entries = append(entries, LogEntry{
				TimestampNS: now + int64(c*1000+i),
				Line:        fmt.Sprintf(`{"service":"svc-%d","msg":"request timeout err=%d"}`, c, i),
			})
		}
		_ = eng.Push(ctx, "", []LogStream{{
			Labels:  map[string]string{"service": fmt.Sprintf("svc-%d", c), "level": "error"},
			Entries: entries,
		}})
		_, _ = eng.SealChunk(ctx, true)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, _, err := eng.QueryLogQL(ctx, `{service="svc-5",level="error"} |= "timeout"`, 0, 0, 50)
		if err != nil || len(res) != 1 {
			b.Fatalf("query failed: len=%d err=%v", len(res), err)
		}
	}
}
