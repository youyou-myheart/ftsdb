package logs_test

import (
	"context"
	"testing"

	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
	"github.com/youyou-myheart/ftsdb/internal/logs"
)

func TestLogsEngineFilterAndTimeBoundsUnit(t *testing.T) {
	ctx := context.Background()
	b := storage.NewMemory(storage.MemoryOptions{EnableCold: true})
	defer b.Close()

	eng, err := logs.Open(ctx, logs.Options{Backend: b, NodeID: "log-ut", ColdChunks: true})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close(ctx)

	err = eng.Push(ctx, "p1", []logs.LogStream{
		{
			Labels: map[string]string{"service": "fmaster", "level": "warn"},
			Entries: []logs.LogEntry{
				{TimestampNS: 1000, Line: "pg recovery started"},
				{TimestampNS: 2000, Line: "pg recovery finished"},
			},
		},
		{
			Labels:  map[string]string{"service": "fmeta", "level": "info"},
			Entries: []logs.LogEntry{{TimestampNS: 1500, Line: "leader heartbeat ok"}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	res, err := eng.Query(ctx, map[string]string{"service": "fmaster"}, "finished", 1500, 2500, 10)
	if err != nil || len(res) != 1 || len(res[0].Entries) != 1 || res[0].Entries[0].TimestampNS != 2000 {
		t.Fatalf("unexpected log query result: %+v err=%v", res, err)
	}
}
