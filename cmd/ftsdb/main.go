package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/youyou-myheart/fstore-rsm/pkg/authority"
	"github.com/youyou-myheart/fstore-rsm/pkg/httpx"
	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
	"github.com/youyou-myheart/ftsdb/internal/logs"
	"github.com/youyou-myheart/ftsdb/internal/rules"
	"github.com/youyou-myheart/ftsdb/internal/tsdb"
)

func main() {
	listen := flag.String("listen", ":9300", "HTTP listen address")
	nodeID := flag.String("node-id", "ftsdb-1", "node ID")
	master := flag.String("fstore-master", os.Getenv("FSTORE_MASTER"), "FStore FMaster endpoint (empty = memory backend)")
	hotPool := flag.String("fstore-hot-pool", os.Getenv("FSTORE_HOT_POOL"), "FStore hot pool name")
	coldPool := flag.String("fstore-cold-pool", os.Getenv("FSTORE_COLD_POOL"), "optional FStore cold EC pool name")
	shards := flag.Int("shards", 1, "number of horizontal TSDB & Logs RSM shards")
	authMode := flag.String("authority", "kv", "RSM authority mode: kv | fha")
	fhaShard := flag.Uint("fha-shard", 201, "FHA shard ID when --authority=fha")
	fhaVoters := flag.String("fha-voters", "", "comma-separated 5 FHA voter IDs when --authority=fha")
	fhaBootstrap := flag.Bool("fha-bootstrap", false, "bootstrap FHA group on startup")
	autoSealSamples := flag.Int("auto-seal-samples", 0, "auto-seal TSDB head when sample count reaches threshold (0=manual)")
	autoSealInterval := flag.Duration("auto-seal-interval", 0, "optional periodic maintenance/compaction interval")
	ruleInterval := flag.Duration("rule-eval-interval", 15*time.Second, "recording/alerting rule evaluation interval")
	retention := flag.Duration("retention", 0, "optional block/log TTL retention duration (0=forever)")
	authToken := flag.String("auth-token", os.Getenv("API_AUTH_TOKEN"), "optional Bearer/API-Key auth token")
	rateRPS := flag.Float64("rate-limit-rps", 0, "optional per-tenant RPS rate limit (0=disabled)")
	tlsCert := flag.String("tls-cert", "", "optional TLS cert file")
	tlsKey := flag.String("tls-key", "", "optional TLS key file")
	flag.Parse()

	var backend storage.Backend
	var err error
	if *master != "" {
		backend, err = storage.OpenFStore(storage.FStoreOptions{
			Master:   *master,
			HotPool:  *hotPool,
			ColdPool: *coldPool,
		})
		if err != nil {
			log.Fatalf("open fstore backend: %v", err)
		}
	} else {
		backend = storage.NewMemory()
	}
	defer backend.Close()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var authFactory func(domain string) (authority.Authority, error)
	if *authMode == "fha" {
		parts := strings.Split(*fhaVoters, ",")
		if len(parts) != 5 {
			log.Fatalf("--fha-voters requires 5 comma-separated voter IDs")
		}
		var voters [5]string
		copy(voters[:], parts)
		authFactory = func(domain string) (authority.Authority, error) {
			return authority.NewFHA(ctx, authority.FHAOptions{
				Master:                 *master,
				ShardID:                uint32(*fhaShard),
				Provision:              true,
				Bootstrap:              *fhaBootstrap,
				Group:                  fmt.Sprintf("ftsdb-%s", domain),
				NodeID:                 *nodeID,
				Address:                *listen,
				Voters:                 voters,
				AutoElection:           true,
				AutoCheckpointInterval: 60 * time.Second,
			})
		}
	}

	tsEng, err := tsdb.OpenSharded(ctx, *shards, tsdb.Options{
		Backend:          backend,
		NodeID:           *nodeID,
		Address:          *listen,
		ColdBlocks:       true,
		AutoSealSamples:  *autoSealSamples,
		AutoSealInterval: *autoSealInterval,
		Retention:        *retention,
	}, authFactory)
	if err != nil {
		log.Fatalf("open tsdb: %v", err)
	}
	defer tsEng.Close(context.Background())

	logEng, err := logs.OpenSharded(ctx, *shards, logs.Options{
		Backend:    backend,
		NodeID:     *nodeID,
		Address:    *listen,
		ColdChunks: true,
		Retention:  *retention,
	}, authFactory)
	if err != nil {
		log.Fatalf("open logs: %v", err)
	}
	defer logEng.Close(context.Background())

	ruleEng := rules.New(tsEng)
	ruleEng.Start(ctx, *ruleInterval)

	mw := httpx.NewMiddleware(httpx.Config{
		Service:      "ftsdb",
		AuthToken:    *authToken,
		RateLimitRPS: *rateRPS,
	})

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"status":"ok","service":"ftsdb"}`))
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		fmt.Fprintf(w, "ftsdb_ingested_samples_total %d\n", tsEng.TotalSamples())
		fmt.Fprintf(w, "ftsdb_sealed_blocks_total %d\n", tsEng.TotalBlocks())
		fmt.Fprintf(w, "ftsdb_shards %d\n", tsEng.ShardCount())
		fmt.Fprintf(w, "ftsdb_ingested_log_lines_total %d\n", logEng.TotalLines())
		fmt.Fprintf(w, "ftsdb_log_cache_hits_total %d\n", logEng.CacheHits())
		fmt.Fprintf(w, "ftsdb_rule_evaluations_total %d\n", ruleEng.TotalEvaluations())
		fmt.Fprintf(w, "ftsdb_alerts_fired_total %d\n", ruleEng.TotalFires())
		mw.WritePrometheusMetrics(w)
	})
	mux.HandleFunc("POST /api/v1/write", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			RequestID string             `json:"request_id,omitempty"`
			Series    []tsdb.WriteSeries `json:"series"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := tsEng.Write(r.Context(), req.RequestID, req.Series); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	// Native Prometheus Remote Write endpoint (Snappy + prompb.WriteRequest)
	mux.HandleFunc("POST /api/v1/remote_write", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(io.LimitReader(r.Body, 32<<20))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		snappyEnc := r.Header.Get("Content-Encoding") == "" || strings.EqualFold(r.Header.Get("Content-Encoding"), "snappy")
		series, err := tsdb.DecodePrometheusRemoteWrite(body, snappyEnc)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := tsEng.Write(r.Context(), "", series); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /api/v1/query", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("query")
		evalMS, _ := strconv.ParseInt(r.URL.Query().Get("time"), 10, 64)
		res, err := tsEng.QueryInstant(r.Context(), q, evalMS)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var payload any = res
		if r.URL.Query().Get("format") == "prometheus" {
			payload = tsdb.FormatPrometheusVector(res)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": map[string]any{"resultType": "vector", "result": payload}})
	})
	mux.HandleFunc("GET /api/v1/query_range", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("query")
		start, _ := strconv.ParseInt(r.URL.Query().Get("start"), 10, 64)
		end, _ := strconv.ParseInt(r.URL.Query().Get("end"), 10, 64)
		step, _ := strconv.ParseInt(r.URL.Query().Get("step"), 10, 64)
		if end == 0 {
			end = time.Now().UnixMilli()
		}
		res, err := tsEng.QueryRangeWithStep(r.Context(), q, start, end, step)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var payload any = res
		if r.URL.Query().Get("format") == "prometheus" {
			payload = tsdb.FormatPrometheusMatrix(res)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": map[string]any{"resultType": "matrix", "result": payload}})
	})
	mux.HandleFunc("GET /api/v1/labels", func(w http.ResponseWriter, r *http.Request) {
		names, err := tsEng.LabelNames(r.Context())
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": names})
	})
	mux.HandleFunc("GET /api/v1/label/{name}/values", func(w http.ResponseWriter, r *http.Request) {
		vals, err := tsEng.LabelValues(r.Context(), r.PathValue("name"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": vals})
	})
	mux.HandleFunc("GET /api/v1/series", func(w http.ResponseWriter, r *http.Request) {
		matchExpr := r.URL.Query().Get("match[]")
		if matchExpr == "" {
			matchExpr = r.URL.Query().Get("match")
		}
		start, _ := strconv.ParseInt(r.URL.Query().Get("start"), 10, 64)
		end, _ := strconv.ParseInt(r.URL.Query().Get("end"), 10, 64)
		res, err := tsEng.MatchSeries(r.Context(), matchExpr, start, end)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": res})
	})
	// Alerting & Recording Rules API
	mux.HandleFunc("GET /api/v1/rules", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": map[string]any{"rules": ruleEng.ListRules()}})
	})
	mux.HandleFunc("POST /api/v1/rules", func(w http.ResponseWriter, r *http.Request) {
		var rule rules.Rule
		if err := json.NewDecoder(r.Body).Decode(&rule); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := ruleEng.UpsertRule(rule); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(rule)
	})
	mux.HandleFunc("DELETE /api/v1/rules/{name}", func(w http.ResponseWriter, r *http.Request) {
		ruleEng.DeleteRule(r.PathValue("name"))
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /api/v1/rules/eval", func(w http.ResponseWriter, r *http.Request) {
		firing, rec := ruleEng.EvalOnce(r.Context(), time.Now().UnixMilli())
		_ = json.NewEncoder(w).Encode(map[string]any{"firing": firing, "recorded": rec})
	})
	mux.HandleFunc("GET /api/v1/alerts", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": map[string]any{"alerts": ruleEng.ActiveAlerts()}})
	})
	mux.HandleFunc("POST /api/v1/admin/seal", func(w http.ResponseWriter, r *http.Request) {
		cold := r.URL.Query().Get("cold") != "false"
		blks, err := tsEng.SealAll(r.Context(), cold)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		var first *tsdb.BlockMeta
		if len(blks) > 0 {
			first = blks[0]
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"block": first, "blocks": blks})
	})
	mux.HandleFunc("POST /api/v1/admin/compact", func(w http.ResponseWriter, r *http.Request) {
		cold := r.URL.Query().Get("cold") != "false"
		blks, err := tsEng.CompactAll(r.Context(), 4, cold)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"compacted": blks})
	})
	mux.HandleFunc("POST /api/v1/admin/retention", func(w http.ResponseWriter, r *http.Request) {
		tsTrim, err := tsEng.EnforceRetentionAll(r.Context())
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		logTrim, _ := logEng.EnforceRetentionAll(r.Context())
		_ = json.NewEncoder(w).Encode(map[string]any{"trimmed_tsdb_blocks": tsTrim, "trimmed_log_chunks": logTrim})
	})
	// Loki Logs API (Sharded + LogQL + Labels + Live Tail SSE)
	mux.HandleFunc("POST /loki/api/v1/push", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			RequestID string           `json:"request_id,omitempty"`
			Streams   []logs.LogStream `json:"streams"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := logEng.Push(r.Context(), req.RequestID, req.Streams); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /loki/api/v1/labels", func(w http.ResponseWriter, r *http.Request) {
		names, err := logEng.LabelNames(r.Context())
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": names})
	})
	mux.HandleFunc("GET /loki/api/v1/label/{name}/values", func(w http.ResponseWriter, r *http.Request) {
		vals, err := logEng.LabelValues(r.Context(), r.PathValue("name"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": vals})
	})
	mux.HandleFunc("GET /loki/api/v1/query_range", func(w http.ResponseWriter, r *http.Request) {
		start, _ := strconv.ParseInt(r.URL.Query().Get("start"), 10, 64)
		end, _ := strconv.ParseInt(r.URL.Query().Get("end"), 10, 64)
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		if limit <= 0 {
			limit = 200
		}
		if logql := r.URL.Query().Get("query"); logql != "" {
			res, count, err := logEng.QueryLogQL(r.Context(), logql, start, end, limit)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": map[string]any{"result": res, "count": count}})
			return
		}
		selector := map[string]string{}
		if svc := r.URL.Query().Get("service"); svc != "" {
			selector["service"] = svc
		}
		if lvl := r.URL.Query().Get("level"); lvl != "" {
			selector["level"] = lvl
		}
		contains := r.URL.Query().Get("contains")
		res, err := logEng.Query(r.Context(), selector, contains, start, end, limit)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": map[string]any{"result": res}})
	})
	mux.HandleFunc("GET /loki/api/v1/tail", func(w http.ResponseWriter, r *http.Request) {
		logql := r.URL.Query().Get("query")
		if logql == "" {
			http.Error(w, "query is required", http.StatusBadRequest)
			return
		}
		startNS, _ := strconv.ParseInt(r.URL.Query().Get("start"), 10, 64)
		maxEvents, _ := strconv.Atoi(r.URL.Query().Get("max_events"))
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		flusher, _ := w.(http.Flusher)
		sent := 0
		ticker := time.NewTicker(300 * time.Millisecond)
		defer ticker.Stop()
		for {
			streams, _, err := logEng.QueryLogQL(r.Context(), logql, startNS, 0, 100)
			if err == nil {
				for _, s := range streams {
					for _, e := range s.Entries {
						if e.TimestampNS >= startNS {
							startNS = e.TimestampNS + 1
						}
						raw, _ := json.Marshal(map[string]any{"stream": s.Labels, "entry": e})
						fmt.Fprintf(w, "data: %s\n\n", raw)
						sent++
						if maxEvents > 0 && sent >= maxEvents {
							if flusher != nil {
								flusher.Flush()
							}
							return
						}
					}
				}
				if flusher != nil {
					flusher.Flush()
				}
			}
			select {
			case <-r.Context().Done():
				return
			case <-ticker.C:
			}
		}
	})
	mux.HandleFunc("POST /loki/api/v1/admin/seal", func(w http.ResponseWriter, r *http.Request) {
		cold := r.URL.Query().Get("cold") != "false"
		chs, err := logEng.SealAll(r.Context(), cold)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		var first *logs.LogChunkMeta
		if len(chs) > 0 {
			first = chs[0]
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"chunk": first, "chunks": chs})
	})

	log.Printf("ftsdb (%s) listening on %s (shards=%d fstore-master=%q authority=%s)", *nodeID, *listen, *shards, *master, *authMode)
	if err := httpx.ListenAndServe(ctx, *listen, mw.Wrap(mux), *tlsCert, *tlsKey); err != nil {
		log.Fatal(err)
	}
}
