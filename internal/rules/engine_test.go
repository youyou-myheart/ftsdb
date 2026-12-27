package rules

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
	"github.com/youyou-myheart/ftsdb/internal/tsdb"
)

func TestAlertingAndRecordingRulesWithWebhook(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemory()
	defer mem.Close()

	sharded, err := tsdb.OpenSharded(ctx, 2, tsdb.Options{Backend: mem, Domain: "rules-ts", ColdBlocks: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer sharded.Close(ctx)

	now := time.Now().UnixMilli()
	_ = sharded.Write(ctx, "w1", []tsdb.WriteSeries{
		{Labels: map[string]string{"__name__": "cpu_pct", "node": "n1"}, Samples: []tsdb.Sample{{TimestampMS: now - 1000, Value: 92.5}}},
		{Labels: map[string]string{"__name__": "cpu_pct", "node": "n2"}, Samples: []tsdb.Sample{{TimestampMS: now - 1000, Value: 35.0}}},
	})

	var webhookHits atomic.Int32
	wh := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		webhookHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer wh.Close()

	re := New(sharded)
	if err := re.UpsertRule(Rule{
		Name:         "record_avg_cpu",
		Kind:         "record",
		Expr:         "avg(cpu_pct)",
		RecordMetric: "cluster_cpu_avg",
		Enabled:      true,
	}); err != nil {
		t.Fatal(err)
	}
	if err := re.UpsertRule(Rule{
		Name:       "HighCPU",
		Kind:       "alert",
		Expr:       "cpu_pct",
		Op:         ">",
		Threshold:  80.0,
		ForMS:      5000,
		WebhookURL: wh.URL,
		Labels:     map[string]string{"severity": "critical"},
		Enabled:    true,
	}); err != nil {
		t.Fatal(err)
	}

	// Eval 1: enters pending state (ForMS=5000 not elapsed yet), recording rule writes cluster_cpu_avg!
	firing1, rec1 := re.EvalOnce(ctx, now)
	if firing1 != 0 || rec1 != 1 || webhookHits.Load() != 0 {
		t.Fatalf("eval1 mismatch: firing=%d rec=%d wh=%d", firing1, rec1, webhookHits.Load())
	}
	// Verify recording rule wrote back into TSDB!
	recSeries, err := sharded.QueryInstant(ctx, "cluster_cpu_avg", now+1000)
	if err != nil || len(recSeries) != 1 || recSeries[0].Samples[0].Value != 63.75 {
		t.Fatalf("recording rule output mismatch: %+v err=%v", recSeries, err)
	}

	// Eval 2 (+6s): transitions from pending -> firing & invokes webhook!
	firing2, _ := re.EvalOnce(ctx, now+6000)
	if firing2 != 1 || webhookHits.Load() != 1 {
		t.Fatalf("eval2 expected 1 firing & 1 webhook, got firing=%d wh=%d", firing2, webhookHits.Load())
	}
	alerts := re.ActiveAlerts()
	if len(alerts) != 1 || alerts[0].State != "firing" || alerts[0].Labels["node"] != "n1" {
		t.Fatalf("unexpected active alerts: %+v", alerts)
	}
}
