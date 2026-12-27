package tsdb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/youyou-myheart/fstore-rsm/pkg/authority"
	"github.com/youyou-myheart/fstore-rsm/pkg/lru"
	"github.com/youyou-myheart/fstore-rsm/pkg/rsm"
	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

// Sample is a single (timestamp_ms, float64) observation.
type Sample struct {
	TimestampMS int64   `json:"t"`
	Value       float64 `json:"v"`
}

// WriteSeries is the ingestion payload for one time series.
type WriteSeries struct {
	Labels  map[string]string `json:"labels"`
	Samples []Sample          `json:"samples"`
}

// BlockMeta describes one sealed immutable TSDB Block Blob stored in FStore Hot or Cold EC Space.
type BlockMeta struct {
	BlockID     string       `json:"block_id"`
	MinTS       int64        `json:"min_ts"`
	MaxTS       int64        `json:"max_ts"`
	BlobSeqID   uint64       `json:"blob_seq_id"`
	Tier        storage.Tier `json:"tier"`
	ByteLength  uint64       `json:"byte_length"`
	SeriesCount int          `json:"series_count"`
	SampleCount int          `json:"sample_count"`
	Level       int          `json:"level,omitempty"` // 1=initial seal, 2+=compacted
	LabelBloom  [8]uint64    `json:"label_bloom,omitempty"`
}

func bloomHash(k, v string) (uint64, uint64) {
	const (
		offset uint64 = 14695981039346656037
		prime  uint64 = 1099511628211
	)
	h1 := offset
	for i := 0; i < len(k); i++ {
		h1 ^= uint64(k[i])
		h1 *= prime
	}
	h1 ^= '='
	h1 *= prime
	for i := 0; i < len(v); i++ {
		h1 ^= uint64(v[i])
		h1 *= prime
	}
	h2 := (h1>>32)|(h1<<32) ^ 0x9e3779b97f4a7c15
	return h1, h2
}

func bloomAdd(b *[8]uint64, k, v string) {
	h1, h2 := bloomHash(k, v)
	for i := uint64(0); i < 4; i++ {
		bit := (h1 + i*h2) & 511
		b[bit>>6] |= 1 << (bit & 63)
	}
}

func bloomMayContain(b *[8]uint64, k, v string) bool {
	if *b == ([8]uint64{}) {
		return true
	}
	h1, h2 := bloomHash(k, v)
	for i := uint64(0); i < 4; i++ {
		bit := (h1 + i*h2) & 511
		if (b[bit>>6] & (1 << (bit & 63))) == 0 {
			return false
		}
	}
	return true
}

func blockMayMatch(blk *BlockMeta, matchers []LabelMatcher) bool {
	for _, m := range matchers {
		if m.Op == "=" && !bloomMayContain(&blk.LabelBloom, m.Name, m.Value) {
			return false
		}
	}
	return true
}

type tsOp struct {
	Kind          string        `json:"kind"` // "write" | "seal" | "compact" | "trim"
	Series        []WriteSeries `json:"series,omitempty"`
	Block         *BlockMeta    `json:"block,omitempty"`
	ReplacedBlobs []uint64      `json:"replaced_blobs,omitempty"`
}

type headSeries struct {
	Key     string            `json:"key"`
	Labels  map[string]string `json:"labels"`
	Samples []Sample          `json:"samples"`
}

type tsSnapshot struct {
	Head   []headSeries `json:"head"`
	Blocks []BlockMeta  `json:"blocks"`
}

func canonicalKey(labels map[string]string) string {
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

type tsFSM struct {
	mu          sync.RWMutex
	head        map[string]*headSeries
	headSamples int
	postings    map[string]map[string]struct{} // "k=v" -> set of series keys
	blocks      []BlockMeta
}

func newTSFSM() *tsFSM {
	return &tsFSM{
		head:     make(map[string]*headSeries),
		postings: make(map[string]map[string]struct{}),
	}
}

func (f *tsFSM) indexSeriesLocked(key string, labels map[string]string) {
	for k, v := range labels {
		pk := k + "=" + v
		if f.postings[pk] == nil {
			f.postings[pk] = make(map[string]struct{})
		}
		f.postings[pk][key] = struct{}{}
	}
}

func (f *tsFSM) applyWriteLocked(series []WriteSeries) {
	for _, ws := range series {
		if len(ws.Labels) == 0 || len(ws.Samples) == 0 {
			continue
		}
		key := canonicalKey(ws.Labels)
		hs := f.head[key]
		if hs == nil {
			lbl := make(map[string]string, len(ws.Labels))
			for k, v := range ws.Labels {
				lbl[k] = v
			}
			hs = &headSeries{Key: key, Labels: lbl}
			f.head[key] = hs
			f.indexSeriesLocked(key, lbl)
		}
		needSort := false
		var lastTS int64 = math.MinInt64
		if len(hs.Samples) > 0 {
			lastTS = hs.Samples[len(hs.Samples)-1].TimestampMS
		}
		for _, sp := range ws.Samples {
			if sp.TimestampMS < lastTS {
				needSort = true
			} else {
				lastTS = sp.TimestampMS
			}
		}
		hs.Samples = append(hs.Samples, ws.Samples...)
		f.headSamples += len(ws.Samples)
		if needSort {
			sort.Slice(hs.Samples, func(i, j int) bool {
				return hs.Samples[i].TimestampMS < hs.Samples[j].TimestampMS
			})
		}
	}
}

func (f *tsFSM) Apply(_ uint64, payload []byte) ([]byte, error) {
	// Zero-reflection binary WAL fast path (TSW1)
	if len(payload) >= 4 && string(payload[:4]) == walMagicTS {
		series, err := DecodeWriteWAL(payload)
		if err != nil {
			return nil, err
		}
		f.mu.Lock()
		f.applyWriteLocked(series)
		f.mu.Unlock()
		return nil, nil
	}

	var op tsOp
	if err := json.Unmarshal(payload, &op); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	switch op.Kind {
	case "write":
		f.applyWriteLocked(op.Series)
		return nil, nil

	case "seal":
		if op.Block == nil {
			return nil, errors.New("missing block metadata")
		}
		blk := *op.Block
		f.blocks = append(f.blocks, blk)
		remTotal := 0
		for k, hs := range f.head {
			rem := hs.Samples[:0]
			for _, sp := range hs.Samples {
				if sp.TimestampMS > blk.MaxTS {
					rem = append(rem, sp)
				}
			}
			if len(rem) == 0 {
				delete(f.head, k)
			} else {
				hs.Samples = rem
				remTotal += len(rem)
			}
		}
		f.headSamples = remTotal
		f.rebuildPostingsLocked()
		return nil, nil

	case "compact":
		if op.Block == nil {
			return nil, errors.New("missing compacted block metadata")
		}
		drop := make(map[uint64]bool, len(op.ReplacedBlobs))
		for _, id := range op.ReplacedBlobs {
			drop[id] = true
		}
		kept := f.blocks[:0]
		for _, b := range f.blocks {
			if !drop[b.BlobSeqID] {
				kept = append(kept, b)
			}
		}
		kept = append(kept, *op.Block)
		sort.Slice(kept, func(i, j int) bool { return kept[i].MinTS < kept[j].MinTS })
		f.blocks = append([]BlockMeta(nil), kept...)
		return nil, nil

	case "trim":
		drop := make(map[uint64]bool, len(op.ReplacedBlobs))
		for _, id := range op.ReplacedBlobs {
			drop[id] = true
		}
		kept := f.blocks[:0]
		for _, b := range f.blocks {
			if !drop[b.BlobSeqID] {
				kept = append(kept, b)
			}
		}
		f.blocks = append([]BlockMeta(nil), kept...)
		return nil, nil

	default:
		return nil, fmt.Errorf("unknown tsdb op %q", op.Kind)
	}
}

func (f *tsFSM) rebuildPostingsLocked() {
	f.postings = make(map[string]map[string]struct{})
	for k, hs := range f.head {
		f.indexSeriesLocked(k, hs.Labels)
	}
}

func (f *tsFSM) Snapshot() ([]byte, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	keys := make([]string, 0, len(f.head))
	for k := range f.head {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	head := make([]headSeries, 0, len(keys))
	for _, k := range keys {
		head = append(head, *f.head[k])
	}
	return json.Marshal(tsSnapshot{Head: head, Blocks: f.blocks})
}

func (f *tsFSM) Restore(_ uint64, snap []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.head = make(map[string]*headSeries)
	f.headSamples = 0
	f.postings = make(map[string]map[string]struct{})
	f.blocks = nil
	if len(snap) == 0 {
		return nil
	}
	var st tsSnapshot
	if err := json.Unmarshal(snap, &st); err != nil {
		return err
	}
	for i := range st.Head {
		cp := st.Head[i]
		f.head[cp.Key] = &cp
		f.headSamples += len(cp.Samples)
	}
	f.blocks = st.Blocks
	f.rebuildPostingsLocked()
	return nil
}

// LabelMatcher matches a single label predicate (=, !=, =~, !~).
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
	default:
		return false
	}
}

func matchAll(labels map[string]string, matchers []LabelMatcher) bool {
	for i := range matchers {
		if !matchers[i].Match(labels) {
			return false
		}
	}
	return true
}

// ParsedQuery represents a parsed PromQL query supporting:
//   - selectors with =, !=, =~, !~
//   - aggregations: sum, avg, min, max, count, quantile(p, ...), rate, irate, increase
//   - grouping modifiers: by (l1, l2) / without (l1, l2)
//   - binary arithmetic: +, -, *, / (between two subqueries or query op scalar)
type ParsedQuery struct {
	Agg      string // "", "sum", "avg", "min", "max", "count", "quantile", "rate", "irate", "increase"
	Param    float64
	GroupBy  []string
	Without  []string
	Matchers []LabelMatcher

	// Optional binary operation
	BinOp       string // "+", "-", "*", "/"
	Left        *ParsedQuery
	Right       *ParsedQuery
	RightScalar *float64
}

var (
	promMatcherRe = regexp.MustCompile(`([a-zA-Z_][a-zA-Z0-9_]*)\s*(=~|!~|!=|=)\s*"([^"]*)"`)
	promGroupRe   = regexp.MustCompile(`^(sum|avg|min|max|count|stddev)\s+(by|without)\s*\(([^)]*)\)\s*\((.*)\)$`)
	promGroupPost = regexp.MustCompile(`^(sum|avg|min|max|count|stddev)\s*\((.*)\)\s+(by|without)\s*\(([^)]*)\)$`)
)

func splitTopLevelBinOp(expr string) (left, op, right string, ok bool) {
	depthParen, depthBrace, depthBracket := 0, 0, 0
	inQuote := false
	// Scan right-to-left for lowest precedence (+,-) then (*,/)
	for _, ops := range []string{"+-", "*/"} {
		for i := len(expr) - 1; i >= 0; i-- {
			c := expr[i]
			if c == '"' {
				inQuote = !inQuote
				continue
			}
			if inQuote {
				continue
			}
			switch c {
			case ')':
				depthParen++
			case '(':
				depthParen--
			case '}':
				depthBrace++
			case '{':
				depthBrace--
			case ']':
				depthBracket++
			case '[':
				depthBracket--
			default:
				if depthParen == 0 && depthBrace == 0 && depthBracket == 0 && strings.IndexByte(ops, c) >= 0 {
					// Ensure binary operator (surrounded by non-empty left & right, and not negative number)
					l := strings.TrimSpace(expr[:i])
					r := strings.TrimSpace(expr[i+1:])
					if l != "" && r != "" {
						return l, string(c), r, true
					}
				}
			}
		}
	}
	return "", "", "", false
}

func splitLabelList(raw string) []string {
	var out []string
	for _, p := range strings.Split(raw, ",") {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

// ParsePromQL parses an extended PromQL subset including by/without grouping,
// rate/irate/increase/quantile, and binary arithmetic (+, -, *, /).
func ParsePromQL(expr string) (ParsedQuery, error) {
	expr = strings.TrimSpace(expr)
	if expr == "" {
		return ParsedQuery{}, errors.New("empty PromQL expression")
	}

	// Check top-level binary expression (e.g. "sum(err) / sum(total)" or "rate(ops[1m]) * 60")
	if lExpr, op, rExpr, ok := splitTopLevelBinOp(expr); ok {
		lq, err := ParsePromQL(lExpr)
		if err != nil {
			return ParsedQuery{}, err
		}
		if sc, serr := strconv.ParseFloat(rExpr, 64); serr == nil {
			return ParsedQuery{BinOp: op, Left: &lq, RightScalar: &sc}, nil
		}
		rq, err := ParsePromQL(rExpr)
		if err != nil {
			return ParsedQuery{}, err
		}
		return ParsedQuery{BinOp: op, Left: &lq, Right: &rq}, nil
	}

	var pq ParsedQuery
	if m := promGroupRe.FindStringSubmatch(expr); m != nil {
		pq.Agg = m[1]
		if m[2] == "by" {
			pq.GroupBy = splitLabelList(m[3])
		} else {
			pq.Without = splitLabelList(m[3])
		}
		expr = strings.TrimSpace(m[4])
	} else if m := promGroupPost.FindStringSubmatch(expr); m != nil {
		pq.Agg = m[1]
		if m[3] == "by" {
			pq.GroupBy = splitLabelList(m[4])
		} else {
			pq.Without = splitLabelList(m[4])
		}
		expr = strings.TrimSpace(m[2])
	} else if strings.HasPrefix(expr, "quantile(") && strings.HasSuffix(expr, ")") {
		inner := strings.TrimSpace(expr[len("quantile(") : len(expr)-1])
		comma := strings.IndexByte(inner, ',')
		if comma <= 0 {
			return ParsedQuery{}, errors.New("quantile requires (q, expr)")
		}
		q, err := strconv.ParseFloat(strings.TrimSpace(inner[:comma]), 64)
		if err != nil || q < 0 || q > 1 {
			return ParsedQuery{}, errors.New("invalid quantile parameter")
		}
		pq.Agg = "quantile"
		pq.Param = q
		expr = strings.TrimSpace(inner[comma+1:])
	} else if strings.HasPrefix(expr, "histogram_quantile(") && strings.HasSuffix(expr, ")") {
		inner := strings.TrimSpace(expr[len("histogram_quantile(") : len(expr)-1])
		comma := strings.IndexByte(inner, ',')
		if comma <= 0 {
			return ParsedQuery{}, errors.New("histogram_quantile requires (q, expr)")
		}
		q, err := strconv.ParseFloat(strings.TrimSpace(inner[:comma]), 64)
		if err != nil || q < 0 || q > 1 {
			return ParsedQuery{}, errors.New("invalid histogram_quantile parameter")
		}
		pq.Agg = "histogram_quantile"
		pq.Param = q
		expr = strings.TrimSpace(inner[comma+1:])
	} else if (strings.HasPrefix(expr, "topk(") || strings.HasPrefix(expr, "bottomk(")) && strings.HasSuffix(expr, ")") {
		fn := "topk"
		if strings.HasPrefix(expr, "bottomk(") {
			fn = "bottomk"
		}
		inner := strings.TrimSpace(expr[len(fn)+1 : len(expr)-1])
		comma := strings.IndexByte(inner, ',')
		if comma <= 0 {
			return ParsedQuery{}, errors.New(fn + " requires (k, expr)")
		}
		kVal, err := strconv.ParseFloat(strings.TrimSpace(inner[:comma]), 64)
		if err != nil || kVal <= 0 {
			return ParsedQuery{}, errors.New("invalid " + fn + " k parameter")
		}
		pq.Agg = fn
		pq.Param = kVal
		expr = strings.TrimSpace(inner[comma+1:])
	} else {
		for _, fn := range []string{"sum", "avg", "min", "max", "count", "stddev", "abs", "ceil", "floor", "irate", "increase", "rate"} {
			prefix := fn + "("
			if strings.HasPrefix(expr, prefix) && strings.HasSuffix(expr, ")") {
				pq.Agg = fn
				expr = strings.TrimSpace(expr[len(prefix) : len(expr)-1])
				break
			}
		}
	}

	// Strip optional [1m] range vector suffix for rate/irate/increase.
	if idx := strings.LastIndex(expr, "["); idx > 0 && strings.HasSuffix(expr, "]") {
		expr = strings.TrimSpace(expr[:idx])
	}

	metricName := expr
	brace := strings.IndexByte(expr, '{')
	if brace >= 0 {
		end := strings.LastIndexByte(expr, '}')
		if end < brace {
			return ParsedQuery{}, errors.New("malformed label selector")
		}
		metricName = strings.TrimSpace(expr[:brace])
		inner := expr[brace+1 : end]
		for _, m := range promMatcherRe.FindAllStringSubmatch(inner, -1) {
			pq.Matchers = append(pq.Matchers, LabelMatcher{Name: m[1], Op: m[2], Value: m[3]})
		}
	}
	if metricName != "" {
		pq.Matchers = append(pq.Matchers, LabelMatcher{Name: "__name__", Op: "=", Value: metricName})
	}
	if len(pq.Matchers) == 0 {
		return ParsedQuery{}, errors.New("query must specify metric name or label matcher")
	}
	return pq, nil
}

type cachedBlock struct {
	series   []SeriesData
	postings map[string][]int // "k=v" -> indices in series
	bytes    int64
}

func buildCachedBlock(series []SeriesData) *cachedBlock {
	p := make(map[string][]int)
	var approx int64 = 128
	for i, s := range series {
		approx += int64(64 + len(s.Samples)*16)
		for k, v := range s.Labels {
			pk := k + "=" + v
			p[pk] = append(p[pk], i)
			approx += int64(len(k) + len(v) + 16)
		}
	}
	return &cachedBlock{series: series, postings: p, bytes: approx}
}

// Engine is the FStore-backed Time-Series Database engine with FTS2 Gorilla compression,
// binary TSW1 WAL, Auto-Seal, Block Compaction, TTL Retention GC, and Parallel Cold Reads.
type Engine struct {
	backend         storage.Backend
	fsm             *tsFSM
	rsm             *rsm.Engine
	coldBlocks      bool
	autoSealSamples int
	retentionMS     int64
	blkCache        *lru.Cache[uint64, *cachedBlock]

	reqSeq       atomic.Uint64
	sealing      atomic.Bool
	sealCh       chan struct{}
	stopCh       chan struct{}
	wg           sync.WaitGroup
	totalSamples atomic.Uint64
	totalBlocks  atomic.Uint64
	totalCompact atomic.Uint64
	totalTrimmed atomic.Uint64
}

type Options struct {
	Domain             string
	Backend            storage.Backend
	NodeID             string
	Address            string
	Authority          authority.Authority
	ColdBlocks         bool
	AutoSealSamples    int           // auto-seal head when samples >= threshold (0 = manual)
	AutoSealInterval   time.Duration // optional periodic background seal+compact+retention check
	Retention          time.Duration // drop blocks older than Retention (0 = keep forever)
	BlockCacheMaxItems int           // default 64
	BlockCacheMaxBytes int64         // default 64 MiB
}

func Open(ctx context.Context, o Options) (*Engine, error) {
	if o.Backend == nil {
		return nil, errors.New("tsdb: Backend is required")
	}
	if o.Domain == "" {
		o.Domain = "ftsdb-metrics-0"
	}
	if o.NodeID == "" {
		o.NodeID = "ftsdb-node-1"
	}
	if o.Address == "" {
		o.Address = "127.0.0.1:9300"
	}
	if o.BlockCacheMaxItems <= 0 {
		o.BlockCacheMaxItems = 64
	}
	if o.BlockCacheMaxBytes <= 0 {
		o.BlockCacheMaxBytes = 64 << 20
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
	fsm := newTSFSM()
	eng, err := rsm.Open(ctx, rsm.Options{
		Domain:          o.Domain,
		Backend:         o.Backend,
		Authority:       auth,
		StateMachine:    fsm,
		MaxBatchOps:     512,
		SegmentMaxBytes: 16 << 20,
		ColdCheckpoints: o.ColdBlocks,
	})
	if err != nil {
		return nil, err
	}
	e := &Engine{
		backend:         o.Backend,
		fsm:             fsm,
		rsm:             eng,
		coldBlocks:      o.ColdBlocks,
		autoSealSamples: o.AutoSealSamples,
		retentionMS:     o.Retention.Milliseconds(),
		blkCache:        lru.New[uint64, *cachedBlock](o.BlockCacheMaxItems, o.BlockCacheMaxBytes),
		sealCh:          make(chan struct{}, 4),
		stopCh:          make(chan struct{}),
	}
	e.wg.Add(1)
	go e.maintenanceLoop(o.AutoSealInterval)
	return e, nil
}

func (e *Engine) maintenanceLoop(interval time.Duration) {
	defer e.wg.Done()
	var ticker *time.Ticker
	var tickCh <-chan time.Time
	if interval > 0 {
		ticker = time.NewTicker(interval)
		tickCh = ticker.C
		defer ticker.Stop()
	}
	for {
		select {
		case <-e.stopCh:
			return
		case <-e.sealCh:
			mctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			_, _ = e.SealBlock(mctx, e.coldBlocks)
			if e.retentionMS > 0 {
				_, _ = e.EnforceRetention(mctx)
			}
			cancel()
			e.sealing.Store(false)
		case <-tickCh:
			mctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			if e.autoSealSamples > 0 {
				e.fsm.mu.RLock()
				n := e.fsm.headSamples
				e.fsm.mu.RUnlock()
				if n >= e.autoSealSamples {
					_, _ = e.SealBlock(mctx, e.coldBlocks)
				}
			}
			if len(e.Blocks()) >= 4 {
				_, _ = e.CompactBlocks(mctx, 4, e.coldBlocks)
			}
			if e.retentionMS > 0 {
				_, _ = e.EnforceRetention(mctx)
			}
			cancel()
		}
	}
}

func (e *Engine) nextReq(op string) string {
	return fmt.Sprintf("ts-%s-%d-%d", op, time.Now().UnixNano(), e.reqSeq.Add(1))
}

func (e *Engine) Write(ctx context.Context, requestID string, series []WriteSeries) error {
	if len(series) == 0 {
		return nil
	}
	var count uint64
	for _, s := range series {
		count += uint64(len(s.Samples))
	}
	raw := EncodeWriteWAL(series)
	if _, _, err := e.rsm.Submit(ctx, requestID, raw); err != nil {
		return err
	}
	e.totalSamples.Add(count)

	if e.autoSealSamples > 0 {
		e.fsm.mu.RLock()
		cur := e.fsm.headSamples
		e.fsm.mu.RUnlock()
		if cur >= e.autoSealSamples && e.sealing.CompareAndSwap(false, true) {
			select {
			case e.sealCh <- struct{}{}:
			default:
				e.sealing.Store(false)
			}
		}
	}
	return nil
}

// SealBlock compacts current hot samples into an FTS2 Gorilla bit-packed immutable Block
// stored in FStore Cold RS EC Space (when coldTier==true) and checkpoints RSM state.
func (e *Engine) SealBlock(ctx context.Context, coldTier bool) (*BlockMeta, error) {
	e.fsm.mu.RLock()
	if len(e.fsm.head) == 0 {
		e.fsm.mu.RUnlock()
		return nil, nil
	}
	var series []SeriesData
	var minTS int64 = math.MaxInt64
	var maxTS int64 = math.MinInt64
	totalSamples := 0
	for _, hs := range e.fsm.head {
		if len(hs.Samples) == 0 {
			continue
		}
		cpSamples := append([]Sample(nil), hs.Samples...)
		if cpSamples[0].TimestampMS < minTS {
			minTS = cpSamples[0].TimestampMS
		}
		if cpSamples[len(cpSamples)-1].TimestampMS > maxTS {
			maxTS = cpSamples[len(cpSamples)-1].TimestampMS
		}
		totalSamples += len(cpSamples)
		series = append(series, SeriesData{Labels: hs.Labels, Samples: cpSamples})
	}
	e.fsm.mu.RUnlock()
	if len(series) == 0 {
		return nil, nil
	}

	encoded, err := EncodeBlock(series)
	if err != nil {
		return nil, err
	}
	tier := storage.TierHot
	if coldTier && e.backend.HasColdTier() {
		tier = storage.TierCold
	}
	blkID := fmt.Sprintf("ftsdb-blk-%d-%d-%d", minTS, maxTS, time.Now().UnixNano())
	seqID, err := e.backend.PutImmutableBlob(ctx, tier, blkID, blkID, encoded)
	if err != nil {
		return nil, err
	}
	var bloom [8]uint64
	for _, s := range series {
		for k, v := range s.Labels {
			bloomAdd(&bloom, k, v)
		}
	}
	meta := BlockMeta{
		BlockID:     blkID,
		MinTS:       minTS,
		MaxTS:       maxTS,
		BlobSeqID:   seqID,
		Tier:        tier,
		ByteLength:  uint64(len(encoded)),
		SeriesCount: len(series),
		SampleCount: totalSamples,
		Level:       1,
		LabelBloom:  bloom,
	}
	cb := buildCachedBlock(series)
	e.blkCache.Put(seqID, cb, cb.bytes)
	opRaw, _ := json.Marshal(tsOp{Kind: "seal", Block: &meta})
	if _, _, err := e.rsm.Submit(ctx, e.nextReq("seal"), opRaw); err != nil {
		_ = e.backend.DeleteBlob(ctx, tier, seqID)
		return nil, err
	}
	_, _ = e.rsm.Checkpoint(ctx)
	e.totalBlocks.Add(1)
	return &meta, nil
}

// CompactBlocks merges up to maxBlocks oldest sealed blocks into one larger FTS2 Cold EC Block
// and physically deletes the superseded small block blobs.
func (e *Engine) CompactBlocks(ctx context.Context, maxBlocks int, coldTier bool) (*BlockMeta, error) {
	if maxBlocks < 2 {
		maxBlocks = 2
	}
	blocks := e.Blocks()
	if len(blocks) < 2 {
		return nil, nil
	}
	sort.Slice(blocks, func(i, j int) bool { return blocks[i].MinTS < blocks[j].MinTS })
	if len(blocks) > maxBlocks {
		blocks = blocks[:maxBlocks]
	}

	merged := make(map[string]*SeriesData)
	var minTS int64 = math.MaxInt64
	var maxTS int64 = math.MinInt64
	maxLevel := 1
	for _, blk := range blocks {
		if blk.Level > maxLevel {
			maxLevel = blk.Level
		}
		cb, err := e.loadBlock(ctx, blk)
		if err != nil {
			return nil, err
		}
		for _, s := range cb.series {
			key := canonicalKey(s.Labels)
			sd := merged[key]
			if sd == nil {
				sd = &SeriesData{Labels: s.Labels}
				merged[key] = sd
			}
			sd.Samples = append(sd.Samples, s.Samples...)
		}
	}
	series := make([]SeriesData, 0, len(merged))
	totalSamples := 0
	var bloom [8]uint64
	for _, sd := range merged {
		sort.Slice(sd.Samples, func(i, j int) bool { return sd.Samples[i].TimestampMS < sd.Samples[j].TimestampMS })
		if len(sd.Samples) > 0 {
			if sd.Samples[0].TimestampMS < minTS {
				minTS = sd.Samples[0].TimestampMS
			}
			if sd.Samples[len(sd.Samples)-1].TimestampMS > maxTS {
				maxTS = sd.Samples[len(sd.Samples)-1].TimestampMS
			}
		}
		for k, v := range sd.Labels {
			bloomAdd(&bloom, k, v)
		}
		totalSamples += len(sd.Samples)
		series = append(series, *sd)
	}
	encoded, err := EncodeBlock(series)
	if err != nil {
		return nil, err
	}
	tier := storage.TierHot
	if coldTier && e.backend.HasColdTier() {
		tier = storage.TierCold
	}
	blkID := fmt.Sprintf("ftsdb-cmp-l%d-%d-%d-%d", maxLevel+1, minTS, maxTS, time.Now().UnixNano())
	seqID, err := e.backend.PutImmutableBlob(ctx, tier, blkID, blkID, encoded)
	if err != nil {
		return nil, err
	}
	meta := BlockMeta{
		BlockID:     blkID,
		MinTS:       minTS,
		MaxTS:       maxTS,
		BlobSeqID:   seqID,
		Tier:        tier,
		ByteLength:  uint64(len(encoded)),
		SeriesCount: len(series),
		SampleCount: totalSamples,
		Level:       maxLevel + 1,
		LabelBloom:  bloom,
	}
	replaced := make([]uint64, len(blocks))
	for i, b := range blocks {
		replaced[i] = b.BlobSeqID
	}
	cb := buildCachedBlock(series)
	e.blkCache.Put(seqID, cb, cb.bytes)
	opRaw, _ := json.Marshal(tsOp{Kind: "compact", Block: &meta, ReplacedBlobs: replaced})
	if _, _, err := e.rsm.Submit(ctx, e.nextReq("compact"), opRaw); err != nil {
		_ = e.backend.DeleteBlob(ctx, tier, seqID)
		return nil, err
	}
	for _, old := range blocks {
		e.blkCache.Delete(old.BlobSeqID)
		_ = e.backend.DeleteBlob(ctx, old.Tier, old.BlobSeqID)
	}
	e.totalCompact.Add(1)
	return &meta, nil
}

// EnforceRetention drops sealed blocks whose MaxTS is strictly older than now - Retention
// and physically deletes their FStore Blobs.
func (e *Engine) EnforceRetention(ctx context.Context) (int, error) {
	if e.retentionMS <= 0 {
		return 0, nil
	}
	cutoff := time.Now().UnixMilli() - e.retentionMS
	blocks := e.Blocks()
	var expired []BlockMeta
	for _, b := range blocks {
		if b.MaxTS < cutoff {
			expired = append(expired, b)
		}
	}
	if len(expired) == 0 {
		return 0, nil
	}
	ids := make([]uint64, len(expired))
	for i, b := range expired {
		ids[i] = b.BlobSeqID
	}
	opRaw, _ := json.Marshal(tsOp{Kind: "trim", ReplacedBlobs: ids})
	if _, _, err := e.rsm.Submit(ctx, e.nextReq("trim"), opRaw); err != nil {
		return 0, err
	}
	for _, b := range expired {
		e.blkCache.Delete(b.BlobSeqID)
		_ = e.backend.DeleteBlob(ctx, b.Tier, b.BlobSeqID)
	}
	e.totalTrimmed.Add(uint64(len(expired)))
	return len(expired), nil
}

func (e *Engine) loadBlock(ctx context.Context, blk BlockMeta) (*cachedBlock, error) {
	if cb, ok := e.blkCache.Get(blk.BlobSeqID); ok {
		return cb, nil
	}
	raw, err := e.backend.ReadBlob(ctx, blk.Tier, blk.BlobSeqID)
	if err != nil {
		return nil, fmt.Errorf("read tsdb block %s (%s): %w", blk.BlockID, blk.Tier, err)
	}
	decoded, err := DecodeBlock(raw)
	if err != nil {
		return nil, err
	}
	cb := buildCachedBlock(decoded)
	e.blkCache.Put(blk.BlobSeqID, cb, cb.bytes)
	return cb, nil
}

func (f *tsFSM) selectHeadCandidatesLocked(matchers []LabelMatcher) []*headSeries {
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
		out := make([]*headSeries, 0, len(f.head))
		for _, hs := range f.head {
			if matchAll(hs.Labels, matchers) {
				out = append(out, hs)
			}
		}
		return out
	}
	out := make([]*headSeries, 0, len(smallest))
	for key := range smallest {
		if hs := f.head[key]; hs != nil && matchAll(hs.Labels, matchers) {
			out = append(out, hs)
		}
	}
	return out
}

// QueryRange evaluates an extended PromQL query over [startMS, endMS].
func (e *Engine) QueryRange(ctx context.Context, expr string, startMS, endMS int64) ([]SeriesData, error) {
	return e.QueryRangeWithStep(ctx, expr, startMS, endMS, 0)
}

// QueryRangeWithStep evaluates an extended PromQL query over [startMS, endMS] with optional step alignment.
func (e *Engine) QueryRangeWithStep(ctx context.Context, expr string, startMS, endMS, stepMS int64) ([]SeriesData, error) {
	pq, err := ParsePromQL(expr)
	if err != nil {
		return nil, err
	}
	res, err := e.evalParsed(ctx, pq, startMS, endMS)
	if err != nil {
		return nil, err
	}
	if stepMS > 0 {
		res = resampleStep(res, startMS, endMS, stepMS)
	}
	return res, nil
}

// QueryInstant evaluates an instant PromQL query at evalMS (looking back 5 minutes by default).
func (e *Engine) QueryInstant(ctx context.Context, expr string, evalMS int64) ([]SeriesData, error) {
	if evalMS <= 0 {
		evalMS = time.Now().UnixMilli()
	}
	series, err := e.QueryRange(ctx, expr, evalMS-5*60*1000, evalMS)
	if err != nil {
		return nil, err
	}
	out := make([]SeriesData, 0, len(series))
	for _, s := range series {
		if len(s.Samples) > 0 {
			out = append(out, SeriesData{
				Labels:  s.Labels,
				Samples: []Sample{s.Samples[len(s.Samples)-1]},
			})
		}
	}
	return out, nil
}

func (e *Engine) evalParsed(ctx context.Context, pq ParsedQuery, startMS, endMS int64) ([]SeriesData, error) {
	if pq.BinOp != "" {
		leftRes, err := e.evalParsed(ctx, *pq.Left, startMS, endMS)
		if err != nil {
			return nil, err
		}
		if pq.RightScalar != nil {
			return applyBinaryScalar(pq.BinOp, leftRes, *pq.RightScalar), nil
		}
		rightRes, err := e.evalParsed(ctx, *pq.Right, startMS, endMS)
		if err != nil {
			return nil, err
		}
		return applyBinarySeries(pq.BinOp, leftRes, rightRes), nil
	}

	merged := make(map[string]*SeriesData)
	var candidateBlocks []BlockMeta

	err := e.rsm.Read(ctx, func() error {
		e.fsm.mu.RLock()
		defer e.fsm.mu.RUnlock()
		for i := range e.fsm.blocks {
			blk := &e.fsm.blocks[i]
			if blk.MaxTS >= startMS && blk.MinTS <= endMS && blockMayMatch(blk, pq.Matchers) {
				candidateBlocks = append(candidateBlocks, *blk)
			}
		}
		for _, hs := range e.fsm.selectHeadCandidatesLocked(pq.Matchers) {
			for _, sp := range hs.Samples {
				if sp.TimestampMS >= startMS && sp.TimestampMS <= endMS {
					sd := merged[hs.Key]
					if sd == nil {
						sd = &SeriesData{Labels: hs.Labels}
						merged[hs.Key] = sd
					}
					sd.Samples = append(sd.Samples, sp)
				}
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	// Parallel cold block loading across candidateBlocks (bounded concurrency).
	if len(candidateBlocks) > 0 {
		blockResults := make([][]SeriesData, len(candidateBlocks))
		var firstErr error
		var errMu sync.Mutex
		workers := 4
		if workers > len(candidateBlocks) {
			workers = len(candidateBlocks)
		}
		idxCh := make(chan int, len(candidateBlocks))
		for i := range candidateBlocks {
			idxCh <- i
		}
		close(idxCh)

		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := range idxCh {
					blk := candidateBlocks[i]
					var local []SeriesData
					if cb, ok := e.blkCache.Get(blk.BlobSeqID); ok {
						local = filterCachedBlock(cb, pq.Matchers, startMS, endMS)
					} else if blk.ByteLength > 32<<10 {
						// Selective FTS2 Range-Read: only decompress matched series!
						if sel, used, rerr := ReadBlockSeriesRange(ctx, e.backend, blk.Tier, blk.BlobSeqID, blk.ByteLength, pq.Matchers); rerr == nil && used {
							for _, s := range sel {
								var filt []Sample
								for _, sp := range s.Samples {
									if sp.TimestampMS >= startMS && sp.TimestampMS <= endMS {
										filt = append(filt, sp)
									}
								}
								if len(filt) > 0 {
									local = append(local, SeriesData{Labels: s.Labels, Samples: filt})
								}
							}
						} else {
							cb2, lerr := e.loadBlock(ctx, blk)
							if lerr != nil {
								errMu.Lock()
								if firstErr == nil {
									firstErr = lerr
								}
								errMu.Unlock()
								return
							}
							local = filterCachedBlock(cb2, pq.Matchers, startMS, endMS)
						}
					} else {
						cb2, lerr := e.loadBlock(ctx, blk)
						if lerr != nil {
							errMu.Lock()
							if firstErr == nil {
								firstErr = lerr
							}
							errMu.Unlock()
							return
						}
						local = filterCachedBlock(cb2, pq.Matchers, startMS, endMS)
					}
					blockResults[i] = local
				}
			}()
		}
		wg.Wait()
		if firstErr != nil {
			return nil, firstErr
		}
		for _, list := range blockResults {
			for _, s := range list {
				key := canonicalKey(s.Labels)
				sd := merged[key]
				if sd == nil {
					sd = &SeriesData{Labels: s.Labels}
					merged[key] = sd
				}
				sd.Samples = append(sd.Samples, s.Samples...)
			}
		}
	}

	result := make([]SeriesData, 0, len(merged))
	for _, sd := range merged {
		sort.Slice(sd.Samples, func(i, j int) bool {
			return sd.Samples[i].TimestampMS < sd.Samples[j].TimestampMS
		})
		result = append(result, *sd)
	}
	sort.Slice(result, func(i, j int) bool {
		return canonicalKey(result[i].Labels) < canonicalKey(result[j].Labels)
	})

	if pq.Agg == "" {
		return result, nil
	}
	return applyAgg(pq, result), nil
}

func filterCachedBlock(cb *cachedBlock, matchers []LabelMatcher, startMS, endMS int64) []SeriesData {
	var candIndices []int
	hasEq := false
	for _, m := range matchers {
		if m.Op == "=" {
			hasEq = true
			idxs := cb.postings[m.Name+"="+m.Value]
			if len(idxs) == 0 {
				return nil
			}
			if candIndices == nil || len(idxs) < len(candIndices) {
				candIndices = idxs
			}
		}
	}
	var out []SeriesData
	visit := func(s SeriesData) {
		if !matchAll(s.Labels, matchers) {
			return
		}
		var samples []Sample
		for _, sp := range s.Samples {
			if sp.TimestampMS >= startMS && sp.TimestampMS <= endMS {
				samples = append(samples, sp)
			}
		}
		if len(samples) > 0 {
			out = append(out, SeriesData{Labels: s.Labels, Samples: samples})
		}
	}
	if hasEq {
		for _, idx := range candIndices {
			visit(cb.series[idx])
		}
	} else {
		for _, s := range cb.series {
			visit(s)
		}
	}
	return out
}

func groupLabels(labels map[string]string, groupBy, without []string) map[string]string {
	if len(groupBy) > 0 {
		out := make(map[string]string, len(groupBy))
		for _, k := range groupBy {
			if v, ok := labels[k]; ok {
				out[k] = v
			}
		}
		return out
	}
	if len(without) > 0 {
		drop := make(map[string]bool, len(without)+1)
		drop["__name__"] = true
		for _, k := range without {
			drop[k] = true
		}
		out := make(map[string]string, len(labels))
		for k, v := range labels {
			if !drop[k] {
				out[k] = v
			}
		}
		return out
	}
	return nil
}

func applyAgg(pq ParsedQuery, series []SeriesData) []SeriesData {
	if len(series) == 0 {
		return nil
	}
	switch pq.Agg {
	case "abs", "ceil", "floor":
		out := make([]SeriesData, len(series))
		for i, s := range series {
			sp := make([]Sample, len(s.Samples))
			for j, pt := range s.Samples {
				v := pt.Value
				switch pq.Agg {
				case "abs":
					v = math.Abs(v)
				case "ceil":
					v = math.Ceil(v)
				case "floor":
					v = math.Floor(v)
				}
				sp[j] = Sample{TimestampMS: pt.TimestampMS, Value: v}
			}
			out[i] = SeriesData{Labels: s.Labels, Samples: sp}
		}
		return out

	case "topk", "bottomk":
		k := int(pq.Param)
		if k <= 0 {
			return nil
		}
		cp := append([]SeriesData(nil), series...)
		lastVal := func(s SeriesData) float64 {
			if len(s.Samples) == 0 {
				return 0
			}
			return s.Samples[len(s.Samples)-1].Value
		}
		sort.Slice(cp, func(i, j int) bool {
			if pq.Agg == "topk" {
				return lastVal(cp[i]) > lastVal(cp[j])
			}
			return lastVal(cp[i]) < lastVal(cp[j])
		})
		if len(cp) > k {
			cp = cp[:k]
		}
		return cp

	case "histogram_quantile":
		return evalHistogramQuantile(pq.Param, series)

	case "rate", "irate", "increase":
		out := make([]SeriesData, 0, len(series))
		for _, s := range series {
			if len(s.Samples) < 2 {
				continue
			}
			first := s.Samples[0]
			last := s.Samples[len(s.Samples)-1]
			if pq.Agg == "irate" {
				first = s.Samples[len(s.Samples)-2]
			}
			dt := float64(last.TimestampMS-first.TimestampMS) / 1000.0
			if dt <= 0 {
				continue
			}
			dv := last.Value - first.Value
			if dv < 0 {
				dv = last.Value
			}
			val := dv / dt
			if pq.Agg == "increase" {
				val = dv
			}
			out = append(out, SeriesData{
				Labels:  s.Labels,
				Samples: []Sample{{TimestampMS: last.TimestampMS, Value: val}},
			})
		}
		return out
	}

	type aggGroup struct {
		labels map[string]string
		byTS   map[int64][]float64
	}
	groups := make(map[string]*aggGroup)
	for _, s := range series {
		gl := groupLabels(s.Labels, pq.GroupBy, pq.Without)
		gKey := ""
		if gl != nil {
			gKey = canonicalKey(gl)
		} else {
			gl = map[string]string{"__agg__": pq.Agg}
		}
		g := groups[gKey]
		if g == nil {
			g = &aggGroup{labels: gl, byTS: make(map[int64][]float64)}
			groups[gKey] = g
		}
		for _, sp := range s.Samples {
			g.byTS[sp.TimestampMS] = append(g.byTS[sp.TimestampMS], sp.Value)
		}
	}

	var keys []string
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
		samples := make([]Sample, 0, len(tsList))
		for _, ts := range tsList {
			vals := g.byTS[ts]
			var v float64
			switch pq.Agg {
			case "sum":
				for _, x := range vals {
					v += x
				}
			case "avg":
				for _, x := range vals {
					v += x
				}
				v /= float64(len(vals))
			case "min":
				v = vals[0]
				for _, x := range vals[1:] {
					if x < v {
						v = x
					}
				}
			case "max":
				v = vals[0]
				for _, x := range vals[1:] {
					if x > v {
						v = x
					}
				}
			case "count":
				v = float64(len(vals))
			case "stddev":
				var sum float64
				for _, x := range vals {
					sum += x
				}
				mean := sum / float64(len(vals))
				var sq float64
				for _, x := range vals {
					d := x - mean
					sq += d * d
				}
				v = math.Sqrt(sq / float64(len(vals)))
			case "quantile":
				cp := append([]float64(nil), vals...)
				sort.Float64s(cp)
				pos := pq.Param * float64(len(cp)-1)
				lo := int(math.Floor(pos))
				hi := int(math.Ceil(pos))
				if lo == hi {
					v = cp[lo]
				} else {
					v = cp[lo] + (pos-float64(lo))*(cp[hi]-cp[lo])
				}
			}
			samples = append(samples, Sample{TimestampMS: ts, Value: v})
		}
		out = append(out, SeriesData{Labels: g.labels, Samples: samples})
	}
	return out
}

func binCalc(op string, a, b float64) (float64, bool) {
	switch op {
	case "+":
		return a + b, true
	case "-":
		return a - b, true
	case "*":
		return a * b, true
	case "/":
		if b == 0 {
			return 0, false
		}
		return a / b, true
	}
	return 0, false
}

func applyBinaryScalar(op string, left []SeriesData, scalar float64) []SeriesData {
	out := make([]SeriesData, 0, len(left))
	for _, s := range left {
		var sp []Sample
		for _, pt := range s.Samples {
			if v, ok := binCalc(op, pt.Value, scalar); ok {
				sp = append(sp, Sample{TimestampMS: pt.TimestampMS, Value: v})
			}
		}
		if len(sp) > 0 {
			out = append(out, SeriesData{Labels: s.Labels, Samples: sp})
		}
	}
	return out
}

func stripMetricName(labels map[string]string) string {
	cp := make(map[string]string, len(labels))
	for k, v := range labels {
		if k != "__name__" && k != "__agg__" {
			cp[k] = v
		}
	}
	return canonicalKey(cp)
}

func applyBinarySeries(op string, left, right []SeriesData) []SeriesData {
	rMap := make(map[string]map[int64]float64, len(right))
	for _, rs := range right {
		k := stripMetricName(rs.Labels)
		m := make(map[int64]float64, len(rs.Samples))
		for _, sp := range rs.Samples {
			m[sp.TimestampMS] = sp.Value
		}
		rMap[k] = m
	}
	var out []SeriesData
	for _, ls := range left {
		k := stripMetricName(ls.Labels)
		rm := rMap[k]
		if rm == nil && len(right) == 1 {
			rm = rMap[stripMetricName(right[0].Labels)]
		}
		if rm == nil {
			continue
		}
		var sp []Sample
		for _, pt := range ls.Samples {
			if rv, ok := rm[pt.TimestampMS]; ok {
				if v, valid := binCalc(op, pt.Value, rv); valid {
					sp = append(sp, Sample{TimestampMS: pt.TimestampMS, Value: v})
				}
			}
		}
		if len(sp) > 0 {
			out = append(out, SeriesData{Labels: ls.Labels, Samples: sp})
		}
	}
	return out
}

func resampleStep(series []SeriesData, startMS, endMS, stepMS int64) []SeriesData {
	if stepMS <= 0 || endMS < startMS {
		return series
	}
	out := make([]SeriesData, 0, len(series))
	for _, s := range series {
		if len(s.Samples) == 0 {
			continue
		}
		var grid []Sample
		idx := 0
		for t := startMS; t <= endMS; t += stepMS {
			for idx+1 < len(s.Samples) && s.Samples[idx+1].TimestampMS <= t {
				idx++
			}
			if s.Samples[idx].TimestampMS <= t {
				grid = append(grid, Sample{TimestampMS: t, Value: s.Samples[idx].Value})
			}
		}
		if len(grid) > 0 {
			out = append(out, SeriesData{Labels: s.Labels, Samples: grid})
		}
	}
	return out
}

// LabelNames returns sorted unique label names across live head and sealed blocks (Grafana /api/v1/labels).
func (e *Engine) LabelNames(ctx context.Context) ([]string, error) {
	seen := make(map[string]struct{})
	var blocks []BlockMeta
	if err := e.rsm.Read(ctx, func() error {
		e.fsm.mu.RLock()
		defer e.fsm.mu.RUnlock()
		for _, hs := range e.fsm.head {
			for k := range hs.Labels {
				seen[k] = struct{}{}
			}
		}
		blocks = append(blocks, e.fsm.blocks...)
		return nil
	}); err != nil {
		return nil, err
	}
	for _, b := range blocks {
		if cb, err := e.loadBlock(ctx, b); err == nil {
			for _, s := range cb.series {
				for k := range s.Labels {
					seen[k] = struct{}{}
				}
			}
		}
	}
	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	sort.Strings(out)
	return out, nil
}

// LabelValues returns sorted unique values for a given label name (Grafana /api/v1/label/{name}/values).
func (e *Engine) LabelValues(ctx context.Context, name string) ([]string, error) {
	seen := make(map[string]struct{})
	var blocks []BlockMeta
	if err := e.rsm.Read(ctx, func() error {
		e.fsm.mu.RLock()
		defer e.fsm.mu.RUnlock()
		for _, hs := range e.fsm.head {
			if v, ok := hs.Labels[name]; ok {
				seen[v] = struct{}{}
			}
		}
		blocks = append(blocks, e.fsm.blocks...)
		return nil
	}); err != nil {
		return nil, err
	}
	for _, b := range blocks {
		if cb, err := e.loadBlock(ctx, b); err == nil {
			for _, s := range cb.series {
				if v, ok := s.Labels[name]; ok {
					seen[v] = struct{}{}
				}
			}
		}
	}
	out := make([]string, 0, len(seen))
	for v := range seen {
		out = append(out, v)
	}
	sort.Strings(out)
	return out, nil
}

// MatchSeries returns matching label sets for /api/v1/series.
func (e *Engine) MatchSeries(ctx context.Context, expr string, startMS, endMS int64) ([]map[string]string, error) {
	if endMS == 0 {
		endMS = math.MaxInt64
	}
	series, err := e.QueryRange(ctx, expr, startMS, endMS)
	if err != nil {
		return nil, err
	}
	out := make([]map[string]string, len(series))
	for i, s := range series {
		out[i] = s.Labels
	}
	return out, nil
}

func (e *Engine) Blocks() []BlockMeta {
	e.fsm.mu.RLock()
	defer e.fsm.mu.RUnlock()
	return append([]BlockMeta(nil), e.fsm.blocks...)
}

func (e *Engine) CacheStats() lru.Stats { return e.blkCache.Stats() }
func (e *Engine) TotalSamples() uint64  { return e.totalSamples.Load() }
func (e *Engine) TotalBlocks() uint64   { return e.totalBlocks.Load() }
func (e *Engine) TotalCompacts() uint64 { return e.totalCompact.Load() }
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

// --- Multi-Shard Horizontal Scaling (Scatter-Gather Engine) ---

// ShardedEngine distributes series across N independent RSM TSDB shards by series hash
// and performs parallel scatter-gather queries across shards.
type ShardedEngine struct {
	shards []*Engine
}

func OpenSharded(ctx context.Context, numShards int, base Options, authFactory func(domain string) (authority.Authority, error)) (*ShardedEngine, error) {
	if numShards <= 0 {
		numShards = 1
	}
	prefix := base.Domain
	if prefix == "" {
		prefix = "ftsdb-metrics"
	}
	shards := make([]*Engine, numShards)
	for i := 0; i < numShards; i++ {
		opt := base
		if numShards == 1 && base.Domain != "" {
			opt.Domain = base.Domain
		} else {
			opt.Domain = fmt.Sprintf("%s-%d", prefix, i)
		}
		if authFactory != nil {
			a, err := authFactory(opt.Domain)
			if err != nil {
				for j := 0; j < i; j++ {
					_ = shards[j].Close(ctx)
				}
				return nil, err
			}
			opt.Authority = a
		}
		eng, err := Open(ctx, opt)
		if err != nil {
			for j := 0; j < i; j++ {
				_ = shards[j].Close(ctx)
			}
			return nil, err
		}
		shards[i] = eng
	}
	return &ShardedEngine{shards: shards}, nil
}

func (se *ShardedEngine) shardFor(labels map[string]string) int {
	if len(se.shards) == 1 {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(canonicalKey(labels)))
	return int(h.Sum32() % uint32(len(se.shards)))
}

func (se *ShardedEngine) Write(ctx context.Context, requestID string, series []WriteSeries) error {
	if len(se.shards) == 1 {
		return se.shards[0].Write(ctx, requestID, series)
	}
	buckets := make([][]WriteSeries, len(se.shards))
	for _, ws := range series {
		idx := se.shardFor(ws.Labels)
		buckets[idx] = append(buckets[idx], ws)
	}
	var wg sync.WaitGroup
	var errMu sync.Mutex
	var firstErr error
	for i, batch := range buckets {
		if len(batch) == 0 {
			continue
		}
		wg.Add(1)
		go func(idx int, b []WriteSeries) {
			defer wg.Done()
			rid := ""
			if requestID != "" {
				rid = fmt.Sprintf("%s-s%d", requestID, idx)
			}
			if err := se.shards[idx].Write(ctx, rid, b); err != nil {
				errMu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				errMu.Unlock()
			}
		}(i, batch)
	}
	wg.Wait()
	return firstErr
}

func (se *ShardedEngine) QueryRangeWithStep(ctx context.Context, expr string, startMS, endMS, stepMS int64) ([]SeriesData, error) {
	if len(se.shards) == 1 {
		return se.shards[0].QueryRangeWithStep(ctx, expr, startMS, endMS, stepMS)
	}
	pq, err := ParsePromQL(expr)
	if err != nil {
		return nil, err
	}
	res, err := se.evalSharded(ctx, pq, startMS, endMS)
	if err != nil {
		return nil, err
	}
	if stepMS > 0 {
		res = resampleStep(res, startMS, endMS, stepMS)
	}
	return res, nil
}

func (se *ShardedEngine) evalSharded(ctx context.Context, pq ParsedQuery, startMS, endMS int64) ([]SeriesData, error) {
	if pq.BinOp != "" {
		l, err := se.evalSharded(ctx, *pq.Left, startMS, endMS)
		if err != nil {
			return nil, err
		}
		if pq.RightScalar != nil {
			return applyBinaryScalar(pq.BinOp, l, *pq.RightScalar), nil
		}
		r, err := se.evalSharded(ctx, *pq.Right, startMS, endMS)
		if err != nil {
			return nil, err
		}
		return applyBinarySeries(pq.BinOp, l, r), nil
	}
	// Fetch raw matching series from each shard in parallel, then apply cross-shard aggregation once!
	rawPQ := ParsedQuery{Matchers: pq.Matchers}
	parts := make([][]SeriesData, len(se.shards))
	var wg sync.WaitGroup
	var errMu sync.Mutex
	var firstErr error
	for i, sh := range se.shards {
		wg.Add(1)
		go func(idx int, e *Engine) {
			defer wg.Done()
			res, err := e.evalParsed(ctx, rawPQ, startMS, endMS)
			if err != nil {
				errMu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				errMu.Unlock()
				return
			}
			parts[idx] = res
		}(i, sh)
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	var all []SeriesData
	for _, p := range parts {
		all = append(all, p...)
	}
	sort.Slice(all, func(i, j int) bool { return canonicalKey(all[i].Labels) < canonicalKey(all[j].Labels) })
	if pq.Agg == "" {
		return all, nil
	}
	return applyAgg(pq, all), nil
}

func (se *ShardedEngine) QueryInstant(ctx context.Context, expr string, evalMS int64) ([]SeriesData, error) {
	if evalMS <= 0 {
		evalMS = time.Now().UnixMilli()
	}
	series, err := se.QueryRangeWithStep(ctx, expr, evalMS-5*60*1000, evalMS, 0)
	if err != nil {
		return nil, err
	}
	out := make([]SeriesData, 0, len(series))
	for _, s := range series {
		if len(s.Samples) > 0 {
			out = append(out, SeriesData{Labels: s.Labels, Samples: []Sample{s.Samples[len(s.Samples)-1]}})
		}
	}
	return out, nil
}

func (se *ShardedEngine) SealAll(ctx context.Context, coldTier bool) ([]*BlockMeta, error) {
	var out []*BlockMeta
	for _, sh := range se.shards {
		b, err := sh.SealBlock(ctx, coldTier)
		if err != nil {
			return out, err
		}
		if b != nil {
			out = append(out, b)
		}
	}
	return out, nil
}

func (se *ShardedEngine) CompactAll(ctx context.Context, maxBlocks int, coldTier bool) ([]*BlockMeta, error) {
	var out []*BlockMeta
	for _, sh := range se.shards {
		b, err := sh.CompactBlocks(ctx, maxBlocks, coldTier)
		if err != nil {
			return out, err
		}
		if b != nil {
			out = append(out, b)
		}
	}
	return out, nil
}

func (se *ShardedEngine) EnforceRetentionAll(ctx context.Context) (int, error) {
	total := 0
	for _, sh := range se.shards {
		n, err := sh.EnforceRetention(ctx)
		if err != nil {
			return total, err
		}
		total += n
	}
	return total, nil
}

func (se *ShardedEngine) LabelNames(ctx context.Context) ([]string, error) {
	seen := make(map[string]struct{})
	for _, sh := range se.shards {
		names, err := sh.LabelNames(ctx)
		if err != nil {
			return nil, err
		}
		for _, n := range names {
			seen[n] = struct{}{}
		}
	}
	out := make([]string, 0, len(seen))
	for n := range seen {
		out = append(out, n)
	}
	sort.Strings(out)
	return out, nil
}

func (se *ShardedEngine) LabelValues(ctx context.Context, name string) ([]string, error) {
	seen := make(map[string]struct{})
	for _, sh := range se.shards {
		vals, err := sh.LabelValues(ctx, name)
		if err != nil {
			return nil, err
		}
		for _, v := range vals {
			seen[v] = struct{}{}
		}
	}
	out := make([]string, 0, len(seen))
	for v := range seen {
		out = append(out, v)
	}
	sort.Strings(out)
	return out, nil
}

func (se *ShardedEngine) MatchSeries(ctx context.Context, expr string, startMS, endMS int64) ([]map[string]string, error) {
	if endMS == 0 {
		endMS = math.MaxInt64
	}
	series, err := se.QueryRangeWithStep(ctx, expr, startMS, endMS, 0)
	if err != nil {
		return nil, err
	}
	out := make([]map[string]string, len(series))
	for i, s := range series {
		out[i] = s.Labels
	}
	return out, nil
}

func (se *ShardedEngine) TotalSamples() uint64 {
	var t uint64
	for _, sh := range se.shards {
		t += sh.TotalSamples()
	}
	return t
}

func (se *ShardedEngine) TotalBlocks() uint64 {
	var t uint64
	for _, sh := range se.shards {
		t += sh.TotalBlocks()
	}
	return t
}

func (se *ShardedEngine) ShardCount() int { return len(se.shards) }

func (se *ShardedEngine) Close(ctx context.Context) error {
	var first error
	for _, sh := range se.shards {
		if err := sh.Close(ctx); err != nil && first == nil {
			first = err
		}
	}
	return first
}
