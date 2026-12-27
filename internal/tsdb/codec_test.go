package tsdb_test

import (
	"encoding/json"
	"testing"

	"github.com/youyou-myheart/ftsdb/internal/tsdb"
)

func TestFTS1CodecCompressionAndPromQLParserUnit(t *testing.T) {
	// 1. Verify FTS1 delta-of-delta + XOR + zlib achieves >= 3x compression vs JSON.
	samples := make([]tsdb.Sample, 200)
	for i := range samples {
		samples[i] = tsdb.Sample{TimestampMS: int64(1700000000000 + i*15000), Value: 42.5 + float64(i%5)*0.25}
	}
	in := []tsdb.SeriesData{{
		Labels:  map[string]string{"__name__": "node_cpu_util", "host": "gpu-01", "cluster": "prod"},
		Samples: samples,
	}}
	jsonBytes, _ := json.Marshal(in)
	ftsBytes, err := tsdb.EncodeBlock(in)
	if err != nil {
		t.Fatal(err)
	}
	ratio := float64(len(jsonBytes)) / float64(len(ftsBytes))
	if ratio < 3.0 {
		t.Fatalf("expected FTS1 compression ratio >= 3.0x vs JSON, got %.2fx (%d -> %d bytes)", ratio, len(jsonBytes), len(ftsBytes))
	}
	out, err := tsdb.DecodeBlock(ftsBytes)
	if err != nil || len(out) != 1 || len(out[0].Samples) != 200 {
		t.Fatalf("DecodeBlock mismatch: len=%d err=%v", len(out), err)
	}
	if out[0].Samples[199] != samples[199] {
		t.Fatalf("last sample mismatch: %+v vs %+v", out[0].Samples[199], samples[199])
	}
	if _, err := tsdb.DecodeBlock([]byte("BAD!")); err == nil {
		t.Fatal("expected error for invalid FTS1 magic")
	}

	// 2. PromQL parser unit coverage across all operators & aggregations.
	cases := []string{
		`http_requests_total`,
		`http_requests_total{code!="500",method=~"GET|POST",path!~"/health.*"}`,
		`sum(fstore_qps{role="fserver"})`,
		`avg(fstore_qps{role="fserver"})`,
		`min(fstore_qps{role="fserver"})`,
		`max(fstore_qps{role="fserver"})`,
		`count(fstore_qps{role="fserver"})`,
		`rate(fstore_bytes_total{node="fs1"}[5m])`,
	}
	for _, c := range cases {
		if _, err := tsdb.ParsePromQL(c); err != nil {
			t.Fatalf("ParsePromQL(%q) failed: %v", c, err)
		}
	}
	if _, err := tsdb.ParsePromQL(""); err == nil {
		t.Fatal("expected error on empty query")
	}
	if _, err := tsdb.ParsePromQL("bad{unclosed"); err == nil {
		t.Fatal("expected error on unclosed brace")
	}
}
