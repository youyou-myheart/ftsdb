package tsdb

import (
	"math"
	"sort"
	"strconv"
)

type histBucket struct {
	upper float64
	count float64
}

// evalHistogramQuantile computes standard Prometheus linear bucket interpolation
// across series carrying the `le` bucket label, grouped by all other labels.
func evalHistogramQuantile(q float64, series []SeriesData) []SeriesData {
	type histGroup struct {
		labels map[string]string
		byTS   map[int64][]histBucket
	}
	groups := make(map[string]*histGroup)
	for _, s := range series {
		leStr, ok := s.Labels["le"]
		if !ok {
			continue
		}
		var upper float64
		if leStr == "+Inf" {
			upper = math.Inf(1)
		} else {
			var err error
			upper, err = strconv.ParseFloat(leStr, 64)
			if err != nil {
				continue
			}
		}
		gl := make(map[string]string, len(s.Labels))
		for k, v := range s.Labels {
			if k != "le" && k != "__name__" {
				gl[k] = v
			}
		}
		gk := canonicalKey(gl)
		g := groups[gk]
		if g == nil {
			g = &histGroup{labels: gl, byTS: make(map[int64][]histBucket)}
			groups[gk] = g
		}
		for _, sp := range s.Samples {
			g.byTS[sp.TimestampMS] = append(g.byTS[sp.TimestampMS], histBucket{upper: upper, count: sp.Value})
		}
	}

	keys := make([]string, 0, len(groups))
	for k := range groups {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	out := make([]SeriesData, 0, len(keys))
	for _, k := range keys {
		g := groups[k]
		tsList := make([]int64, 0, len(g.byTS))
		for ts := range g.byTS {
			tsList = append(tsList, ts)
		}
		sort.Slice(tsList, func(i, j int) bool { return tsList[i] < tsList[j] })
		var samples []Sample
		for _, ts := range tsList {
			bks := g.byTS[ts]
			sort.Slice(bks, func(i, j int) bool { return bks[i].upper < bks[j].upper })
			if len(bks) < 2 {
				continue
			}
			total := bks[len(bks)-1].count
			if total <= 0 {
				continue
			}
			rank := q * total
			val := bks[0].upper
			for i, b := range bks {
				if b.count >= rank {
					if math.IsInf(b.upper, 1) {
						if i > 0 {
							val = bks[i-1].upper
						}
						break
					}
					lower := 0.0
					prevCount := 0.0
					if i > 0 {
						lower = bks[i-1].upper
						prevCount = bks[i-1].count
					}
					span := b.count - prevCount
					if span <= 0 {
						val = b.upper
					} else {
						val = lower + (b.upper-lower)*((rank-prevCount)/span)
					}
					break
				}
			}
			samples = append(samples, Sample{TimestampMS: ts, Value: val})
		}
		if len(samples) > 0 {
			out = append(out, SeriesData{Labels: g.labels, Samples: samples})
		}
	}
	return out
}

// FormatPrometheusMatrix formats []SeriesData into Grafana/Prometheus HTTP API wire format:
// [{"metric": {...}, "values": [[unixSecFloat, "valueStr"], ...]}]
func FormatPrometheusMatrix(series []SeriesData) []map[string]any {
	out := make([]map[string]any, len(series))
	for i, s := range series {
		vals := make([][2]any, len(s.Samples))
		for j, sp := range s.Samples {
			vals[j] = [2]any{float64(sp.TimestampMS) / 1000.0, strconv.FormatFloat(sp.Value, 'f', -1, 64)}
		}
		out[i] = map[string]any{"metric": s.Labels, "values": vals}
	}
	return out
}

// FormatPrometheusVector formats []SeriesData into Grafana/Prometheus instant vector wire format:
// [{"metric": {...}, "value": [unixSecFloat, "valueStr"]}]
func FormatPrometheusVector(series []SeriesData) []map[string]any {
	out := make([]map[string]any, 0, len(series))
	for _, s := range series {
		if len(s.Samples) == 0 {
			continue
		}
		sp := s.Samples[len(s.Samples)-1]
		out = append(out, map[string]any{
			"metric": s.Labels,
			"value":  [2]any{float64(sp.TimestampMS) / 1000.0, strconv.FormatFloat(sp.Value, 'f', -1, 64)},
		})
	}
	return out
}
