package logs

import (
	"bytes"
	"compress/zlib"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/youyou-myheart/fstore-rsm/pkg/authority"
	"github.com/youyou-myheart/fstore-rsm/pkg/lru"
	"github.com/youyou-myheart/fstore-rsm/pkg/rsm"
	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

const walMagicLog = "LGW1"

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

// LogChunkMeta indexes one sealed compressed immutable Log Chunk Blob in FStore (Hot or Cold EC),
// accelerated by dual 512-bit Bloom filters (Label pairs + Line tokens/trigrams).
type LogChunkMeta struct {
	ChunkID    string       `json:"chunk_id"`
	MinNS      int64        `json:"min_ns"`
	MaxNS      int64        `json:"max_ns"`
	BlobSeqID  uint64       `json:"blob_seq_id"`
	Tier       storage.Tier `json:"tier"`
	LineCount  int          `json:"line_count"`
	LabelBloom [8]uint64    `json:"label_bloom,omitempty"`
	TokenBloom [8]uint64    `json:"token_bloom,omitempty"`
}

func fnvPair(s string) (uint64, uint64) {
	const (
		offset uint64 = 14695981039346656037
		prime  uint64 = 1099511628211
	)
	h1 := offset
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		h1 ^= uint64(c)
		h1 *= prime
	}
	h2 := (h1>>32)|(h1<<32) ^ 0x9e3779b97f4a7c15
	return h1, h2
}

func bloomSet(b *[8]uint64, s string) {
	h1, h2 := fnvPair(s)
	for i := uint64(0); i < 4; i++ {
		bit := (h1 + i*h2) & 511
		b[bit>>6] |= 1 << (bit & 63)
	}
}

func bloomHas(b *[8]uint64, s string) bool {
	if *b == ([8]uint64{}) {
		return true
	}
	h1, h2 := fnvPair(s)
	for i := uint64(0); i < 4; i++ {
		bit := (h1 + i*h2) & 511
		if (b[bit>>6] & (1 << (bit & 63))) == 0 {
			return false
		}
	}
	return true
}

func indexLineTokens(b *[8]uint64, line string) {
	start := -1
	for i := 0; i <= len(line); i++ {
		isWord := i < len(line) && ((line[i] >= 'a' && line[i] <= 'z') || (line[i] >= 'A' && line[i] <= 'Z') || (line[i] >= '0' && line[i] <= '9') || line[i] == '_')
		if isWord {
			if start < 0 {
				start = i
			}
		} else if start >= 0 {
			tok := line[start:i]
			if len(tok) >= 3 {
				bloomSet(b, tok)
				// Also index 3-byte trigrams for substring matching
				if len(tok) > 3 {
					for j := 0; j+3 <= len(tok); j++ {
						bloomSet(b, tok[j:j+3])
					}
				}
			}
			start = -1
		}
	}
}

func encodeLogWAL(streams []LogStream) []byte {
	size := 8
	for _, s := range streams {
		size += 6
		for k, v := range s.Labels {
			size += 4 + len(k) + len(v)
		}
		for _, e := range s.Entries {
			size += 12 + len(e.Line)
		}
	}
	buf := make([]byte, 0, size)
	buf = append(buf, walMagicLog...)
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(streams)))
	for _, s := range streams {
		buf = binary.LittleEndian.AppendUint16(buf, uint16(len(s.Labels)))
		for k, v := range s.Labels {
			buf = binary.LittleEndian.AppendUint16(buf, uint16(len(k)))
			buf = append(buf, k...)
			buf = binary.LittleEndian.AppendUint16(buf, uint16(len(v)))
			buf = append(buf, v...)
		}
		buf = binary.LittleEndian.AppendUint32(buf, uint32(len(s.Entries)))
		for _, e := range s.Entries {
			buf = binary.LittleEndian.AppendUint64(buf, uint64(e.TimestampNS))
			buf = binary.LittleEndian.AppendUint32(buf, uint32(len(e.Line)))
			buf = append(buf, e.Line...)
		}
	}
	return buf
}

func decodeLogWAL(raw []byte) ([]LogStream, error) {
	if len(raw) < 8 || string(raw[:4]) != walMagicLog {
		return nil, errors.New("logs: invalid LGW1 WAL magic")
	}
	ns := int(binary.LittleEndian.Uint32(raw[4:8]))
	out := make([]LogStream, ns)
	pos := 8
	for i := 0; i < ns; i++ {
		if pos+2 > len(raw) {
			return nil, io.ErrUnexpectedEOF
		}
		nl := int(binary.LittleEndian.Uint16(raw[pos : pos+2]))
		pos += 2
		labels := make(map[string]string, nl)
		for j := 0; j < nl; j++ {
			kl := int(binary.LittleEndian.Uint16(raw[pos : pos+2]))
			pos += 2
			k := string(raw[pos : pos+kl])
			pos += kl
			vl := int(binary.LittleEndian.Uint16(raw[pos : pos+2]))
			pos += 2
			v := string(raw[pos : pos+vl])
			pos += vl
			labels[k] = v
		}
		ne := int(binary.LittleEndian.Uint32(raw[pos : pos+4]))
		pos += 4
		entries := make([]LogEntry, ne)
		for j := 0; j < ne; j++ {
			ts := int64(binary.LittleEndian.Uint64(raw[pos : pos+8]))
			pos += 8
			ll := int(binary.LittleEndian.Uint32(raw[pos : pos+4]))
			pos += 4
			line := string(raw[pos : pos+ll])
			pos += ll
			entries[j] = LogEntry{TimestampNS: ts, Line: line}
		}
		out[i] = LogStream{Labels: labels, Entries: entries}
	}
	return out, nil
}

type logOp struct {
	Kind       string        `json:"kind"` // "push" | "seal" | "trim"
	Streams    []LogStream   `json:"streams,omitempty"`
	Chunk      *LogChunkMeta `json:"chunk,omitempty"`
	DropChunks []uint64      `json:"drop_chunks,omitempty"`
}

type logSnapshot struct {
	Hot    []LogStream    `json:"hot"`
	Chunks []LogChunkMeta `json:"chunks"`
}

type logFSM struct {
	mu       sync.RWMutex
	hot      map[string]*LogStream
	hotLines int
	postings map[string]map[string]struct{} // "k=v" -> set of stream keys
	chunks   []LogChunkMeta
}

func newLogFSM() *logFSM {
	return &logFSM{
		hot:      make(map[string]*LogStream),
		postings: make(map[string]map[string]struct{}),
	}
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

func (f *logFSM) indexStreamLocked(k string, labels map[string]string) {
	for lk, lv := range labels {
		pk := lk + "=" + lv
		if f.postings[pk] == nil {
			f.postings[pk] = make(map[string]struct{})
		}
		f.postings[pk][k] = struct{}{}
	}
}

func (f *logFSM) rebuildPostingsLocked() {
	f.postings = make(map[string]map[string]struct{})
	for k, s := range f.hot {
		f.indexStreamLocked(k, s.Labels)
	}
}

func (f *logFSM) applyPushLocked(streams []LogStream) {
	for _, s := range streams {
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
			f.indexStreamLocked(k, lbl)
		}
		cur.Entries = append(cur.Entries, s.Entries...)
		f.hotLines += len(s.Entries)
	}
}

func (f *logFSM) Apply(_ uint64, payload []byte) ([]byte, error) {
	if len(payload) >= 4 && string(payload[:4]) == walMagicLog {
		streams, err := decodeLogWAL(payload)
		if err != nil {
			return nil, err
		}
		f.mu.Lock()
		f.applyPushLocked(streams)
		f.mu.Unlock()
		return nil, nil
	}

	var op logOp
	if err := json.Unmarshal(payload, &op); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	switch op.Kind {
	case "push":
		f.applyPushLocked(op.Streams)
		return nil, nil
	case "seal":
		if op.Chunk == nil {
			return nil, errors.New("missing log chunk meta")
		}
		f.chunks = append(f.chunks, *op.Chunk)
		remTotal := 0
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
				remTotal += len(rem)
			}
		}
		f.hotLines = remTotal
		f.rebuildPostingsLocked()
		return nil, nil
	case "trim":
		drop := make(map[uint64]bool, len(op.DropChunks))
		for _, id := range op.DropChunks {
			drop[id] = true
		}
		kept := f.chunks[:0]
		for _, c := range f.chunks {
			if !drop[c.BlobSeqID] {
				kept = append(kept, c)
			}
		}
		f.chunks = append([]LogChunkMeta(nil), kept...)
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
	f.hotLines = 0
	f.postings = make(map[string]map[string]struct{})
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
		f.hotLines += len(cp.Entries)
	}
	f.chunks = st.Chunks
	f.rebuildPostingsLocked()
	return nil
}

// --- Full LogQL Parser & Filter Pipeline ---

type LabelMatcher struct {
	Name  string
	Op    string // "=", "!=", "=~", "!~"
	Value string
	re    *regexp.Regexp
}

func (m *LabelMatcher) Match(labels map[string]string) bool {
	v := labels[m.Name]
	switch m.Op {
	case "=":
		return v == m.Value
	case "!=":
		return v != m.Value
	case "=~":
		if m.re == nil {
			m.re, _ = regexp.Compile("^(?:" + m.Value + ")$")
		}
		return m.re != nil && m.re.MatchString(v)
	case "!~":
		if m.re == nil {
			m.re, _ = regexp.Compile("^(?:" + m.Value + ")$")
		}
		return m.re == nil || !m.re.MatchString(v)
	}
	return false
}

type LineFilter struct {
	Op    string // "|=", "!=", "|~", "!~"
	Value string
	re    *regexp.Regexp
}

func (lf *LineFilter) Match(line string) bool {
	switch lf.Op {
	case "|=":
		return strings.Contains(line, lf.Value)
	case "!=":
		return !strings.Contains(line, lf.Value)
	case "|~":
		if lf.re == nil {
			lf.re, _ = regexp.Compile(lf.Value)
		}
		return lf.re != nil && lf.re.MatchString(line)
	case "!~":
		if lf.re == nil {
			lf.re, _ = regexp.Compile(lf.Value)
		}
		return lf.re == nil || !lf.re.MatchString(line)
	}
	return true
}

type ParsedLogQL struct {
	CountOverTime bool
	Matchers      []LabelMatcher
	LineFilters   []LineFilter
	ParseJSON     bool
}

var (
	logMatcherRe = regexp.MustCompile(`([a-zA-Z_][a-zA-Z0-9_]*)\s*(=~|!~|!=|=)\s*"((?:\\.|[^"\\])*)"`)
	logFilterRe  = regexp.MustCompile(`(\|=|!=|\|~|!~)\s*"((?:\\.|[^"\\])*)"`)
)

func unescapeQuoted(s string) string {
	return strings.ReplaceAll(s, `\"`, `"`)
}

// ParseLogQL parses LogQL expressions such as:
//   {service="fos",level=~"err|warn"} |= "timeout" != "health" |~ "code=[45]\\d\\d" | json
//   count_over_time({service="fos"} |= "timeout" [1m])
func ParseLogQL(expr string) (ParsedLogQL, error) {
	expr = strings.TrimSpace(expr)
	if expr == "" {
		return ParsedLogQL{}, errors.New("empty LogQL query")
	}
	var q ParsedLogQL
	if strings.HasPrefix(expr, "count_over_time(") && strings.HasSuffix(expr, ")") {
		q.CountOverTime = true
		expr = strings.TrimSpace(expr[len("count_over_time(") : len(expr)-1])
		if idx := strings.LastIndexByte(expr, '['); idx > 0 && strings.HasSuffix(expr, "]") {
			expr = strings.TrimSpace(expr[:idx])
		}
	}
	openB := strings.IndexByte(expr, '{')
	closeB := strings.IndexByte(expr, '}')
	if openB < 0 || closeB < openB {
		return ParsedLogQL{}, errors.New("LogQL requires {label=\"val\"} stream selector")
	}
	selInner := expr[openB+1 : closeB]
	for _, m := range logMatcherRe.FindAllStringSubmatch(selInner, -1) {
		q.Matchers = append(q.Matchers, LabelMatcher{Name: m[1], Op: m[2], Value: unescapeQuoted(m[3])})
	}
	rest := strings.TrimSpace(expr[closeB+1:])
	for _, fm := range logFilterRe.FindAllStringSubmatch(rest, -1) {
		q.LineFilters = append(q.LineFilters, LineFilter{Op: fm[1], Value: unescapeQuoted(fm[2])})
	}
	if strings.Contains(rest, "| json") {
		q.ParseJSON = true
	}
	return q, nil
}

func matchAllLabels(labels map[string]string, matchers []LabelMatcher) bool {
	for i := range matchers {
		if !matchers[i].Match(labels) {
			return false
		}
	}
	return true
}

func chunkMayMatch(c *LogChunkMeta, q ParsedLogQL) bool {
	for _, m := range q.Matchers {
		if m.Op == "=" && !bloomHas(&c.LabelBloom, m.Name+"="+m.Value) {
			return false
		}
	}
	for _, f := range q.LineFilters {
		if f.Op == "|=" && len(f.Value) >= 3 {
			// Check first 3-char alphanumeric trigram if present in filter string
			if tok := firstAlnumToken(f.Value); len(tok) >= 3 {
				if !bloomHas(&c.TokenBloom, tok[:3]) {
					return false
				}
			}
		}
	}
	return true
}

func firstAlnumToken(s string) string {
	start := -1
	for i := 0; i <= len(s); i++ {
		ok := i < len(s) && ((s[i] >= 'a' && s[i] <= 'z') || (s[i] >= 'A' && s[i] <= 'Z') || (s[i] >= '0' && s[i] <= '9') || s[i] == '_')
		if ok {
			if start < 0 {
				start = i
			}
		} else if start >= 0 {
			if i-start >= 3 {
				return s[start:i]
			}
			start = -1
		}
	}
	return ""
}

type cachedLogChunk struct {
	streams  []LogStream
	postings map[string][]int
	bytes    int64
}

func buildCachedLogChunk(streams []LogStream) *cachedLogChunk {
	p := make(map[string][]int)
	var approx int64 = 128
	for i, s := range streams {
		for k, v := range s.Labels {
			pk := k + "=" + v
			p[pk] = append(p[pk], i)
			approx += int64(len(k) + len(v) + 16)
		}
		for _, e := range s.Entries {
			approx += int64(24 + len(e.Line))
		}
	}
	return &cachedLogChunk{streams: streams, postings: p, bytes: approx}
}

// Engine is the FStore-backed Loki-compatible structured log store with LGW1 binary WAL,
// inverted postings index, dual Label+Token Bloom pruning, LRU chunk cache, and LogQL support.
type Engine struct {
	backend       storage.Backend
	fsm           *logFSM
	rsm           *rsm.Engine
	coldChunks    bool
	autoSealLines int
	retentionNS   int64
	chunkCache    *lru.Cache[uint64, *cachedLogChunk]

	reqSeq       atomic.Uint64
	sealing      atomic.Bool
	sealCh       chan struct{}
	stopCh       chan struct{}
	wg           sync.WaitGroup
	totalLines   atomic.Uint64
	totalChunks  atomic.Uint64
	totalTrimmed atomic.Uint64
}

type Options struct {
	Domain             string
	Backend            storage.Backend
	NodeID             string
	Address            string
	Authority          authority.Authority
	ColdChunks         bool
	AutoSealLines      int           // auto-seal when hot lines >= threshold (0 = manual)
	Retention          time.Duration // drop chunks older than Retention (0 = keep forever)
	ChunkCacheMaxItems int           // default 64
	ChunkCacheMaxBytes int64         // default 64 MiB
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
	if o.ChunkCacheMaxItems <= 0 {
		o.ChunkCacheMaxItems = 64
	}
	if o.ChunkCacheMaxBytes <= 0 {
		o.ChunkCacheMaxBytes = 64 << 20
	}
	auth := o.Authority
	if auth == nil {
		auth = authority.NewKV(authority.KVOptions{
			Backend: o.Backend,
			Domain:  o.Domain,
			OwnerID: o.NodeID,
			Address: o.Address,
		})
	}
	fsm := newLogFSM()
	eng, err := rsm.Open(ctx, rsm.Options{
		Domain:          o.Domain,
		Backend:         o.Backend,
		Authority:       auth,
		StateMachine:    fsm,
		MaxBatchOps:     512,
		SegmentMaxBytes: 16 << 20,
		ColdCheckpoints: o.ColdChunks,
	})
	if err != nil {
		return nil, err
	}
	e := &Engine{
		backend:       o.Backend,
		fsm:           fsm,
		rsm:           eng,
		coldChunks:    o.ColdChunks,
		autoSealLines: o.AutoSealLines,
		retentionNS:   o.Retention.Nanoseconds(),
		chunkCache:    lru.New[uint64, *cachedLogChunk](o.ChunkCacheMaxItems, o.ChunkCacheMaxBytes),
		sealCh:        make(chan struct{}, 4),
		stopCh:        make(chan struct{}),
	}
	e.wg.Add(1)
	go e.sealLoop()
	return e, nil
}

func (e *Engine) sealLoop() {
	defer e.wg.Done()
	for {
		select {
		case <-e.stopCh:
			return
		case <-e.sealCh:
			sctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			_, _ = e.SealChunk(sctx, e.coldChunks)
			if e.retentionNS > 0 {
				_, _ = e.EnforceRetention(sctx)
			}
			cancel()
			e.sealing.Store(false)
		}
	}
}

func (e *Engine) Push(ctx context.Context, requestID string, streams []LogStream) error {
	var lines uint64
	for _, s := range streams {
		lines += uint64(len(s.Entries))
	}
	raw := encodeLogWAL(streams)
	if _, _, err := e.rsm.Submit(ctx, requestID, raw); err != nil {
		return err
	}
	e.totalLines.Add(lines)

	if e.autoSealLines > 0 {
		e.fsm.mu.RLock()
		cur := e.fsm.hotLines
		e.fsm.mu.RUnlock()
		if cur >= e.autoSealLines && e.sealing.CompareAndSwap(false, true) {
			select {
			case e.sealCh <- struct{}{}:
			default:
				e.sealing.Store(false)
			}
		}
	}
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
	var lblBloom, tokBloom [8]uint64
	for _, s := range e.fsm.hot {
		cp := LogStream{Labels: s.Labels, Entries: append([]LogEntry(nil), s.Entries...)}
		for lk, lv := range cp.Labels {
			bloomSet(&lblBloom, lk+"="+lv)
		}
		for _, en := range cp.Entries {
			if en.TimestampNS < minNS {
				minNS = en.TimestampNS
			}
			if en.TimestampNS > maxNS {
				maxNS = en.TimestampNS
			}
			indexLineTokens(&tokBloom, en.Line)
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
		ChunkID:    cid,
		MinNS:      minNS,
		MaxNS:      maxNS,
		BlobSeqID:  seqID,
		Tier:       tier,
		LineCount:  lines,
		LabelBloom: lblBloom,
		TokenBloom: tokBloom,
	}
	cc := buildCachedLogChunk(streams)
	e.chunkCache.Put(seqID, cc, cc.bytes)
	opRaw, _ := json.Marshal(logOp{Kind: "seal", Chunk: &meta})
	if _, _, err := e.rsm.Submit(ctx, fmt.Sprintf("log-seal-%d", e.reqSeq.Add(1)), opRaw); err != nil {
		_ = e.backend.DeleteBlob(ctx, tier, seqID)
		return nil, err
	}
	_, _ = e.rsm.Checkpoint(ctx)
	e.totalChunks.Add(1)
	return &meta, nil
}

func (e *Engine) EnforceRetention(ctx context.Context) (int, error) {
	if e.retentionNS <= 0 {
		return 0, nil
	}
	cutoff := time.Now().UnixNano() - e.retentionNS
	e.fsm.mu.RLock()
	chunks := append([]LogChunkMeta(nil), e.fsm.chunks...)
	e.fsm.mu.RUnlock()
	var expired []LogChunkMeta
	for _, c := range chunks {
		if c.MaxNS < cutoff {
			expired = append(expired, c)
		}
	}
	if len(expired) == 0 {
		return 0, nil
	}
	ids := make([]uint64, len(expired))
	for i, c := range expired {
		ids[i] = c.BlobSeqID
	}
	opRaw, _ := json.Marshal(logOp{Kind: "trim", DropChunks: ids})
	if _, _, err := e.rsm.Submit(ctx, fmt.Sprintf("log-trim-%d", e.reqSeq.Add(1)), opRaw); err != nil {
		return 0, err
	}
	for _, c := range expired {
		e.chunkCache.Delete(c.BlobSeqID)
		_ = e.backend.DeleteBlob(ctx, c.Tier, c.BlobSeqID)
	}
	e.totalTrimmed.Add(uint64(len(expired)))
	return len(expired), nil
}

func (e *Engine) loadChunk(ctx context.Context, c LogChunkMeta) (*cachedLogChunk, error) {
	if cc, ok := e.chunkCache.Get(c.BlobSeqID); ok {
		return cc, nil
	}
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
	cc := buildCachedLogChunk(streams)
	e.chunkCache.Put(c.BlobSeqID, cc, cc.bytes)
	return cc, nil
}

func (f *logFSM) selectHotLocked(matchers []LabelMatcher) []*LogStream {
	var smallest map[string]struct{}
	hasEq := false
	for _, m := range matchers {
		if m.Op == "=" {
			hasEq = true
			p := f.postings[m.Name+"="+m.Value]
			if len(p) == 0 {
				return nil
			}
			if smallest == nil || len(p) < len(smallest) {
				smallest = p
			}
		}
	}
	if !hasEq {
		out := make([]*LogStream, 0, len(f.hot))
		for _, s := range f.hot {
			if matchAllLabels(s.Labels, matchers) {
				out = append(out, s)
			}
		}
		return out
	}
	out := make([]*LogStream, 0, len(smallest))
	for k := range smallest {
		if s := f.hot[k]; s != nil && matchAllLabels(s.Labels, matchers) {
			out = append(out, s)
		}
	}
	return out
}

// Query searches matching labeled log streams across [startNS, endNS] with optional substring filter.
func (e *Engine) Query(ctx context.Context, selector map[string]string, contains string, startNS, endNS int64, limit int) ([]LogStream, error) {
	q := ParsedLogQL{}
	for k, v := range selector {
		q.Matchers = append(q.Matchers, LabelMatcher{Name: k, Op: "=", Value: v})
	}
	if contains != "" {
		q.LineFilters = append(q.LineFilters, LineFilter{Op: "|=", Value: contains})
	}
	return e.evalLogQL(ctx, q, startNS, endNS, limit)
}

// QueryLogQL evaluates a full LogQL stream query or count_over_time() metric query.
func (e *Engine) QueryLogQL(ctx context.Context, expr string, startNS, endNS int64, limit int) ([]LogStream, int, error) {
	q, err := ParseLogQL(expr)
	if err != nil {
		return nil, 0, err
	}
	streams, err := e.evalLogQL(ctx, q, startNS, endNS, limit)
	if err != nil {
		return nil, 0, err
	}
	totalCount := 0
	for _, s := range streams {
		totalCount += len(s.Entries)
	}
	return streams, totalCount, nil
}

func (e *Engine) evalLogQL(ctx context.Context, q ParsedLogQL, startNS, endNS int64, limit int) ([]LogStream, error) {
	if limit <= 0 {
		limit = 200
	}
	var chunks []LogChunkMeta
	merged := make(map[string]*LogStream)

	addStream := func(s LogStream) {
		if !matchAllLabels(s.Labels, q.Matchers) {
			return
		}
		for _, en := range s.Entries {
			if (startNS > 0 && en.TimestampNS < startNS) || (endNS > 0 && en.TimestampNS > endNS) {
				continue
			}
			matched := true
			for i := range q.LineFilters {
				if !q.LineFilters[i].Match(en.Line) {
					matched = false
					break
				}
			}
			if !matched {
				continue
			}
			lbls := s.Labels
			if q.ParseJSON {
				var parsed map[string]any
				if json.Unmarshal([]byte(en.Line), &parsed) == nil && len(parsed) > 0 {
					cp := make(map[string]string, len(s.Labels)+len(parsed))
					for k, v := range s.Labels {
						cp[k] = v
					}
					for k, v := range parsed {
						cp[k] = fmt.Sprint(v)
					}
					lbls = cp
				}
			}
			k := streamKey(lbls)
			cur := merged[k]
			if cur == nil {
				cur = &LogStream{Labels: lbls}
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
		for i := range e.fsm.chunks {
			c := &e.fsm.chunks[i]
			if (endNS == 0 || c.MinNS <= endNS) && (startNS == 0 || c.MaxNS >= startNS) && chunkMayMatch(c, q) {
				chunks = append(chunks, *c)
			}
		}
		for _, s := range e.fsm.selectHotLocked(q.Matchers) {
			addStream(*s)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	for _, c := range chunks {
		cc, err := e.loadChunk(ctx, c)
		if err != nil {
			return nil, err
		}
		var candIndices []int
		hasEq := false
		for _, m := range q.Matchers {
			if m.Op == "=" {
				hasEq = true
				idxs := cc.postings[m.Name+"="+m.Value]
				if len(idxs) == 0 {
					candIndices = nil
					break
				}
				if candIndices == nil || len(idxs) < len(candIndices) {
					candIndices = idxs
				}
			}
		}
		if hasEq {
			for _, idx := range candIndices {
				addStream(cc.streams[idx])
			}
		} else {
			for _, s := range cc.streams {
				addStream(s)
			}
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

func (e *Engine) CacheStats() lru.Stats { return e.chunkCache.Stats() }
func (e *Engine) TotalLines() uint64    { return e.totalLines.Load() }
func (e *Engine) TotalChunks() uint64   { return e.totalChunks.Load() }
func (e *Engine) TotalTrimmed() uint64  { return e.totalTrimmed.Load() }

func (e *Engine) Close(ctx context.Context) error {
	select {
	case <-e.stopCh:
	default:
		close(e.stopCh)
	}
	e.wg.Wait()
	return e.rsm.Close(ctx)
}

func (e *Engine) SimulateCrash() {
	select {
	case <-e.stopCh:
	default:
		close(e.stopCh)
	}
	e.wg.Wait()
	e.rsm.SimulateCrash()
}
