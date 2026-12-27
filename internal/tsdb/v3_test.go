package tsdb

import (
	"context"
	"math"
	"testing"

	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

func TestHistogramQuantileTopkStddevAndPrometheusFormat(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemory()
	defer mem.Close()

	eng, err := Open(ctx, Options{Backend: mem, Domain: "prom-ext"})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close(ctx)

	// Histogram buckets for http_latency_bucket: 50% <= 0.1s, 90% <= 0.5s, 100% <= +Inf (total=100)
	_ = eng.Write(ctx, "h1", []WriteSeries{
		{Labels: map[string]string{"__name__": "http_latency_bucket", "svc": "api", "le": "0.1"}, Samples: []Sample{{1000, 50}}},
		{Labels: map[string]string{"__name__": "http_latency_bucket", "svc": "api", "le": "0.5"}, Samples: []Sample{{1000, 90}}},
		{Labels: map[string]string{"__name__": "http_latency_bucket", "svc": "api", "le": "1.0"}, Samples: []Sample{{1000, 100}}},
		{Labels: map[string]string{"__name__": "http_latency_bucket", "svc": "api", "le": "+Inf"}, Samples: []Sample{{1000, 100}}},
		{Labels: map[string]string{"__name__": "node_load", "node": "n1"}, Samples: []Sample{{1000, -2.3}}},
		{Labels: map[string]string{"__name__": "node_load", "node": "n2"}, Samples: []Sample{{1000, 10.0}}},
		{Labels: map[string]string{"__name__": "node_load", "node": "n3"}, Samples: []Sample{{1000, 4.0}}},
	})

	// P95 should interpolate halfway between 0.5 and 1.0 -> 0.75
	p95, err := eng.QueryRange(ctx, `histogram_quantile(0.95, http_latency_bucket)`, 0, 5000)
	if err != nil || len(p95) != 1 || math.Abs(p95[0].Samples[0].Value-0.75) > 1e-6 {
		t.Fatalf("histogram_quantile P95 expected 0.75, got %+v err=%v", p95, err)
	}

	// topk(2, node_load) -> n2(10), n3(4)
	top2, err := eng.QueryRange(ctx, `topk(2, node_load)`, 0, 5000)
	if err != nil || len(top2) != 2 || top2[0].Labels["node"] != "n2" {
		t.Fatalf("topk failed: %+v err=%v", top2, err)
	}

	// abs(node_load{node="n1"}) -> 2.3
	absRes, err := eng.QueryRange(ctx, `abs(node_load{node="n1"})`, 0, 5000)
	if err != nil || len(absRes) != 1 || math.Abs(absRes[0].Samples[0].Value-2.3) > 1e-6 {
		t.Fatalf("abs failed: %+v err=%v", absRes, err)
	}

	// stddev + Prometheus matrix/vector formatters
	sd, err := eng.QueryRange(ctx, `stddev(node_load)`, 0, 5000)
	if err != nil || len(sd) != 1 || sd[0].Samples[0].Value <= 0 {
		t.Fatalf("stddev failed: %+v err=%v", sd, err)
	}
	mat := FormatPrometheusMatrix(top2)
	vec := FormatPrometheusVector(top2)
	if len(mat) != 2 || len(vec) != 2 {
		t.Fatalf("prometheus wire formatters failed: mat=%d vec=%d", len(mat), len(vec))
	}
}
