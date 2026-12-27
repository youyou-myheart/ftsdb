package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
	"github.com/youyou-myheart/ftsdb/internal/logs"
	"github.com/youyou-myheart/ftsdb/internal/tsdb"
)

func main() {
	listen := flag.String("listen", ":9300", "HTTP listen address")
	nodeID := flag.String("node-id", "ftsdb-1", "node ID")
	master := flag.String("fstore-master", os.Getenv("FSTORE_MASTER"), "FStore FMaster endpoint (empty = memory backend)")
	hotPool := flag.String("fstore-hot-pool", os.Getenv("FSTORE_HOT_POOL"), "FStore hot pool name")
	coldPool := flag.String("fstore-cold-pool", os.Getenv("FSTORE_COLD_POOL"), "optional FStore cold EC pool name")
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

	tsEng, err := tsdb.Open(ctx, tsdb.Options{
		Backend:    backend,
		NodeID:     *nodeID,
		Address:    *listen,
		ColdBlocks: true,
	})
	if err != nil {
		log.Fatalf("open tsdb: %v", err)
	}
	defer tsEng.Close(context.Background())

	logEng, err := logs.Open(ctx, logs.Options{
		Backend:    backend,
		NodeID:     *nodeID,
		Address:    *listen,
		ColdChunks: true,
	})
	if err != nil {
		log.Fatalf("open logs: %v", err)
	}
	defer logEng.Close(context.Background())

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"status":"ok","service":"ftsdb"}`))
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		fmt.Fprintf(w, "ftsdb_ingested_samples_total %d\n", tsEng.TotalSamples())
		fmt.Fprintf(w, "ftsdb_sealed_blocks_total %d\n", tsEng.TotalBlocks())
		fmt.Fprintf(w, "ftsdb_ingested_log_lines_total %d\n", logEng.TotalLines())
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
	mux.HandleFunc("GET /api/v1/query_range", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("query")
		start, _ := strconv.ParseInt(r.URL.Query().Get("start"), 10, 64)
		end, _ := strconv.ParseInt(r.URL.Query().Get("end"), 10, 64)
		if end == 0 {
			end = time.Now().UnixMilli()
		}
		res, err := tsEng.QueryRange(r.Context(), q, start, end)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": map[string]any{"result": res}})
	})
	mux.HandleFunc("POST /api/v1/admin/seal", func(w http.ResponseWriter, r *http.Request) {
		cold := r.URL.Query().Get("cold") != "false"
		blk, err := tsEng.SealBlock(r.Context(), cold)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"block": blk})
	})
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
	mux.HandleFunc("GET /loki/api/v1/query_range", func(w http.ResponseWriter, r *http.Request) {
		selector := map[string]string{}
		if svc := r.URL.Query().Get("service"); svc != "" {
			selector["service"] = svc
		}
		if lvl := r.URL.Query().Get("level"); lvl != "" {
			selector["level"] = lvl
		}
		contains := r.URL.Query().Get("contains")
		start, _ := strconv.ParseInt(r.URL.Query().Get("start"), 10, 64)
		end, _ := strconv.ParseInt(r.URL.Query().Get("end"), 10, 64)
		res, err := logEng.Query(r.Context(), selector, contains, start, end, 200)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": map[string]any{"result": res}})
	})
	mux.HandleFunc("POST /loki/api/v1/admin/seal", func(w http.ResponseWriter, r *http.Request) {
		cold := r.URL.Query().Get("cold") != "false"
		ch, err := logEng.SealChunk(r.Context(), cold)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"chunk": ch})
	})

	srv := &http.Server{Addr: *listen, Handler: mux}
	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()
	log.Printf("ftsdb (%s) listening on %s (fstore-master=%q)", *nodeID, *listen, *master)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
