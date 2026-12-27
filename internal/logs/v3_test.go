package logs

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

func TestShardedLogEngineScatterGatherAndLabels(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemory()
	defer mem.Close()

	sharded, err := OpenSharded(ctx, 4, Options{Backend: mem, Domain: "sharded-logs", ColdChunks: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer sharded.Close(ctx)

	now := time.Now().UnixNano()
	var streams []LogStream
	for i := 0; i < 8; i++ {
		streams = append(streams, LogStream{
			Labels:  map[string]string{"service": fmt.Sprintf("svc-%d", i), "env": "prod"},
			Entries: []LogEntry{{TimestampNS: now + int64(i), Line: fmt.Sprintf("event timeout from svc-%d", i)}},
		})
	}
	if err := sharded.Push(ctx, "sh-1", streams); err != nil {
		t.Fatal(err)
	}
	if _, err := sharded.SealAll(ctx, true); err != nil {
		t.Fatal(err)
	}

	res, cnt, err := sharded.QueryLogQL(ctx, `{env="prod"} |= "timeout"`, 0, 0, 100)
	if err != nil || cnt != 8 || len(res) != 8 {
		t.Fatalf("sharded LogQL scatter-gather failed: streams=%d cnt=%d err=%v", len(res), cnt, err)
	}
	names, err := sharded.LabelNames(ctx)
	if err != nil || len(names) != 2 {
		t.Fatalf("sharded LabelNames failed: %v err=%v", names, err)
	}
	svcs, err := sharded.LabelValues(ctx, "service")
	if err != nil || len(svcs) != 8 {
		t.Fatalf("sharded LabelValues failed: %v err=%v", svcs, err)
	}
}
