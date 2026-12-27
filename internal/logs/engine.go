package logs

import (
	"bytes"
	"compress/zlib"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/youyou-myheart/fstore-rsm/pkg/authority"
	"github.com/youyou-myheart/fstore-rsm/pkg/rsm"
	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

// LogEntry is one structured log line.
type LogEntry struct {
	TimestampNS int64  `json:"ts_ns"`
	Line        string `json:"line"`
}

// LogStream represents a Loki-compatible labeled log stream.
type LogStream struct {
	Labels  map[string]string `json:"stream"`
	Entries []LogEntry        `json:"entries"`
}

// LogChunkMeta indexes one sealed compressed immutable Log Chunk Blob in FStore (Hot or Cold EC).
type LogChunkMeta struct {
	ChunkID   string       `json:"chunk_id"`
	MinNS     int64        `json:"min_ns"`
	MaxNS     int64        `json:"max_ns"`
	BlobSeqID uint64       `json:"blob_seq_id"`
	Tier      storage.Tier `json:"tier"`
	LineCount int          `json:"line_count"`
}

type logOp struct {
	Kind    string        `json:"kind"` // "push" | "seal"
	Streams []LogStream   `json:"streams,omitempty"`
	Chunk   *LogChunkMeta `json:"chunk,omitempty"`
}

type logSnapshot struct {
	Hot    []LogStream    `json:"hot"`
	Chunks []LogChunkMeta `json:"chunks"`
}

type logFSM struct {
	mu     sync.RWMutex
	hot    map[string]*LogStream
	chunks []LogChunkMeta
}

func newLogFSM() *logFSM {
	return &logFSM{hot: make(map[string]*LogStream)}
}

func streamKey(labels map[string]string) string {
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for i, k := range keys {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(labels[k])
	}
	return b.String()
}

func (f *logFSM) Apply(_ uint64, payload []byte) ([]byte, error) {
	var op logOp
	if err := json.Unmarshal(payload, &op); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	switch op.Kind {
	case "push":
		for _, s := range op.Streams {
			if len(s.Entries) == 0 {
				continue
			}
			k := streamKey(s.Labels)
			cur := f.hot[k]
			if cur == nil {
				lbl := make(map[string]string, len(s.Labels))
				for lk, lv := range s.Labels {
					lbl[lk] = lv
				}
				cur = &LogStream{Labels: lbl}
				f.hot[k] = cur
			}
			cur.Entries = append(cur.Entries, s.Entries...)
		}
		return nil, nil
	case "seal":
		if op.Chunk == nil {
			return nil, errors.New("missing log chunk meta")
		}
		f.chunks = append(f.chunks, *op.Chunk)
		for k, s := range f.hot {
			rem := s.Entries[:0]
			for _, e := range s.Entries {
				if e.TimestampNS > op.Chunk.MaxNS {
					rem = append(rem, e)
				}
			}
			if len(rem) == 0 {
				delete(f.hot, k)
			} else {
				s.Entries = rem
			}
		}
		return nil, nil
	default:
		return nil, fmt.Errorf("unknown log op %q", op.Kind)
	}
}

func (f *logFSM) Snapshot() ([]byte, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	keys := make([]string, 0, len(f.hot))
	for k := range f.hot {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	hot := make([]LogStream, 0, len(keys))
	for _, k := range keys {
		hot = append(hot, *f.hot[k])
	}
	return json.Marshal(logSnapshot{Hot: hot, Chunks: f.chunks})
}

func (f *logFSM) Restore(_ uint64, snap []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.hot = make(map[string]*LogStream)
	f.chunks = nil
	if len(snap) == 0 {
		return nil
	}
	var st logSnapshot
	if err := json.Unmarshal(snap, &st); err != nil {
		return err
	}
	for i := range st.Hot {
		cp := st.Hot[i]
		f.hot[streamKey(cp.Labels)] = &cp
	}
	f.chunks = st.Chunks
	return nil
}

// Engine is the FStore-backed Loki-compatible structured log store.
type Engine struct {
	backend    storage.Backend
	fsm        *logFSM
	rsm        *rsm.Engine
	reqSeq     atomic.Uint64
	totalLines atomic.Uint64
}

type Options struct {
	Domain     string
	Backend    storage.Backend
	NodeID     string
	Address    string
	ColdChunks bool
}

func Open(ctx context.Context, o Options) (*Engine, error) {
	if o.Backend == nil {
		return nil, errors.New("logs: Backend is required")
	}
	if o.Domain == "" {
		o.Domain = "ftsdb-logs-0"
	}
	if o.NodeID == "" {
		o.NodeID = "ftsdb-node-1"
	}
	if o.Address == "" {
		o.Address = "127.0.0.1:9300"
	}
	auth := authority.NewKV(authority.KVOptions{
		Backend: o.Backend,
		Domain:  o.Domain,
		OwnerID: o.NodeID,
		Address: o.Address,
	})
	fsm := newLogFSM()
	eng, err := rsm.Open(ctx, rsm.Options{
		Domain:          o.Domain,
		Backend:         o.Backend,
		Authority:       auth,
		StateMachine:    fsm,
		MaxBatchOps:     512,
		BatchLinger:     2 * time.Millisecond,
		SegmentMaxBytes: 16 << 20,
		ColdCheckpoints: o.ColdChunks,
	})
	if err != nil {
		return nil, err
	}
	return &Engine{backend: o.Backend, fsm: fsm, rsm: eng}, nil
}

func (e *Engine) Push(ctx context.Context, requestID string, streams []LogStream) error {
	var lines uint64
	for _, s := range streams {
		lines += uint64(len(s.Entries))
	}
	raw, err := json.Marshal(logOp{Kind: "push", Streams: streams})
	if err != nil {
		return err
	}
	if _, _, err := e.rsm.Submit(ctx, requestID, raw); err != nil {
		return err
	}
	e.totalLines.Add(lines)
	return nil
}

func (e *Engine) SealChunk(ctx context.Context, coldTier bool) (*LogChunkMeta, error) {
	e.fsm.mu.RLock()
	if len(e.fsm.hot) == 0 {
		e.fsm.mu.RUnlock()
		return nil, nil
	}
	var streams []LogStream
	var minNS int64 = math.MaxInt64
	var maxNS int64 = math.MinInt64
	lines := 0
	for _, s := range e.fsm.hot {
		cp := LogStream{Labels: s.Labels, Entries: append([]LogEntry(nil), s.Entries...)}
		for _, en := range cp.Entries {
			if en.TimestampNS < minNS {
				minNS = en.TimestampNS
			}
			if en.TimestampNS > maxNS {
				maxNS = en.TimestampNS
			}
			lines++
		}
		streams = append(streams, cp)
	}
	e.fsm.mu.RUnlock()

	rawJSON, _ := json.Marshal(streams)
	var compressed bytes.Buffer
	zw := zlib.NewWriter(&compressed)
	_, _ = zw.Write(rawJSON)
	_ = zw.Close()

	tier := storage.TierHot
	if coldTier && e.backend.HasColdTier() {
		tier = storage.TierCold
	}
	cid := fmt.Sprintf("ftsdb-log-%d-%d-%d", minNS, maxNS, time.Now().UnixNano())
	seqID, err := e.backend.PutImmutableBlob(ctx, tier, cid, cid, compressed.Bytes())
	if err != nil {
		return nil, err
	}
	meta := LogChunkMeta{
		ChunkID:   cid,
		MinNS:     minNS,
		MaxNS:     maxNS,
		BlobSeqID: seqID,
		Tier:      tier,
		LineCount: lines,
	}
	opRaw, _ := json.Marshal(logOp{Kind: "seal", Chunk: &meta})
	if _, _, err := e.rsm.Submit(ctx, fmt.Sprintf("log-seal-%d", e.reqSeq.Add(1)), opRaw); err != nil {
		_ = e.backend.DeleteBlob(ctx, tier, seqID)
		return nil, err
	}
	_, _ = e.rsm.Checkpoint(ctx)
	return &meta, nil
}

func matchLabels(labels, selector map[string]string) bool {
	for k, v := range selector {
		if labels[k] != v {
			return false
		}
	}
	return true
}

// Query searches matching labeled log streams across [startNS, endNS] with optional substring filter.
func (e *Engine) Query(ctx context.Context, selector map[string]string, contains string, startNS, endNS int64, limit int) ([]LogStream, error) {
	if limit <= 0 {
		limit = 200
	}
	var chunks []LogChunkMeta
	merged := make(map[string]*LogStream)

	addStream := func(s LogStream) {
		if !matchLabels(s.Labels, selector) {
			return
		}
		k := streamKey(s.Labels)
		for _, en := range s.Entries {
			if (startNS > 0 && en.TimestampNS < startNS) || (endNS > 0 && en.TimestampNS > endNS) {
				continue
			}
			if contains != "" && !strings.Contains(en.Line, contains) {
				continue
			}
			cur := merged[k]
			if cur == nil {
				cur = &LogStream{Labels: s.Labels}
				merged[k] = cur
			}
			if len(cur.Entries) < limit {
				cur.Entries = append(cur.Entries, en)
			}
		}
	}

	err := e.rsm.Read(ctx, func() error {
		e.fsm.mu.RLock()
		defer e.fsm.mu.RUnlock()
		for _, c := range e.fsm.chunks {
			if (endNS == 0 || c.MinNS <= endNS) && (startNS == 0 || c.MaxNS >= startNS) {
				chunks = append(chunks, c)
			}
		}
		for _, s := range e.fsm.hot {
			addStream(*s)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	for _, c := range chunks {
		raw, err := e.backend.ReadBlob(ctx, c.Tier, c.BlobSeqID)
		if err != nil {
			return nil, err
		}
		zr, err := zlib.NewReader(bytes.NewReader(raw))
		if err != nil {
			return nil, err
		}
		dec, err := io.ReadAll(zr)
		_ = zr.Close()
		if err != nil {
			return nil, err
		}
		var streams []LogStream
		if err := json.Unmarshal(dec, &streams); err != nil {
			return nil, err
		}
		for _, s := range streams {
			addStream(s)
		}
	}

	out := make([]LogStream, 0, len(merged))
	for _, s := range merged {
		sort.Slice(s.Entries, func(i, j int) bool {
			return s.Entries[i].TimestampNS < s.Entries[j].TimestampNS
		})
		out = append(out, *s)
	}
	return out, nil
}

func (e *Engine) TotalLines() uint64              { return e.totalLines.Load() }
func (e *Engine) Close(ctx context.Context) error { return e.rsm.Close(ctx) }
func (e *Engine) SimulateCrash()                  { e.rsm.SimulateCrash() }
