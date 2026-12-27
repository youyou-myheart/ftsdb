package tsdb

import (
	"fmt"
	"testing"
)

func BenchmarkFTS2GorillaEncodeDecode(b *testing.B) {
	series := make([]SeriesData, 20)
	for s := range series {
		samples := make([]Sample, 100)
		for i := range samples {
			samples[i] = Sample{TimestampMS: 1700000000000 + int64(i*1000), Value: 50.0 + float64(s) + float64(i)*0.1}
		}
		series[s] = SeriesData{
			Labels:  map[string]string{"__name__": "node_cpu_seconds", "host": fmt.Sprintf("n%02d", s), "zone": "z1"},
			Samples: samples,
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		raw, err := EncodeBlock(series)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := DecodeBlock(raw); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPromRemoteWriteDecode(b *testing.B) {
	batch := make([]WriteSeries, 32)
	for i := range batch {
		batch[i] = WriteSeries{
			Labels:  map[string]string{"__name__": "http_requests_total", "instance": fmt.Sprintf("10.0.0.%d:8080", i), "method": "POST"},
			Samples: []Sample{{TimestampMS: 1700000000000, Value: float64(i * 10)}},
		}
	}
	wire := EncodePrometheusRemoteWrite(batch)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := DecodePrometheusRemoteWrite(wire, true); err != nil {
			b.Fatal(err)
		}
	}
}
