package tsdb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/youyou-myheart/fstore-rsm/pkg/authority"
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
	LabelBloom  [8]uint64    `json:"label_bloom,omitempty"` // 512-bit Bloom filter over "k=v" label pairs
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
	h2 := (h1 >> 32) | (h1 << 32) ^ 0x9e3779b97f4a7c15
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
	// Empty zero bloom (legacy blocks) conservatively returns true.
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
	Kind   string        `json:"kind"` // "write" | "seal"
	Series []WriteSeries `json:"series,omitempty"`
	Block  *BlockMeta    `json:"block,omitempty"`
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
	mu       sync.RWMutex
	head     map[string]*headSeries
	postings map[string]map[string]struct{} // "k=v" -> set of series keys
	blocks   []BlockMeta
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

func (f *tsFSM) Apply(_ uint64, payload []byte) ([]byte, error) {
	var op tsOp
	if err := json.Unmarshal(payload, &op); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	switch op.Kind {
	case "write":
		for _, ws := range op.Series {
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
			if needSort {
				sort.Slice(hs.Samples, func(i, j int) bool {
					return hs.Samples[i].TimestampMS < hs.Samples[j].TimestampMS
				})
			}
		}
		return nil, nil

	case "seal":
		if op.Block == nil {
			return nil, errors.New("missing block metadata")
		}
		blk := *op.Block
		f.blocks = append(f.blocks, blk)
		// Prune samples <= blk.MaxTS from hot head.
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
			}
		}
		f.rebuildPostingsLocked()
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

// ParsedQuery represents a parsed PromQL-subset query (optional aggregation + selector).
type ParsedQuery struct {
	Agg      string // "", "sum", "avg", "min", "max", "count", "rate"
	Matchers []LabelMatcher
}

var promMatcherRe = regexp.MustCompile(`([a-zA-Z_][a-zA-Z0-9_]*)\s*(=~|!~|!=|=)\s*"([^"]*)"`)

// ParsePromQL parses queries like:
//   fstore_ops_total{node="fs1",op=~"read|write"}
//   sum(fstore_ops_total{node="fs1"})
//   rate(fstore_ops_total{node="fs1"}[1m])
func ParsePromQL(expr string) (ParsedQuery, error) {
	expr = strings.TrimSpace(expr)
	if expr == "" {
		return ParsedQuery{}, errors.New("empty PromQL expression")
	}
	var pq ParsedQuery
	for _, fn := range []string{"sum", "avg", "min", "max", "count", "rate"} {
		prefix := fn + "("
		if strings.HasPrefix(expr, prefix) && strings.HasSuffix(expr, ")") {
			pq.Agg = fn
			expr = strings.TrimSpace(expr[len(prefix) : len(expr)-1])
			break
		}
	}
	// Strip optional [1m] range vector suffix for rate().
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
}

func buildCachedBlock(series []SeriesData) *cachedBlock {
	p := make(map[string][]int)
	for i, s := range series {
		for k, v := range s.Labels {
			pk := k + "=" + v
			p[pk] = append(p[pk], i)
		}
	}
	return &cachedBlock{series: series, postings: p}
}

// Engine is the FStore-backed Time-Series Database engine.
type Engine struct {
	backend    storage.Backend
	fsm        *tsFSM
	rsm        *rsm.Engine
	reqSeq     atomic.Uint64
	blkCacheMu sync.RWMutex
	blkCache   map[uint64]*cachedBlock
	blkMax     int

	totalSamples atomic.Uint64
	totalBlocks  atomic.Uint64
}

type Options struct {
	Domain      string
	Backend     storage.Backend
	NodeID      string
	Address     string
	Authority   authority.Authority
	ColdBlocks  bool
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
	return &Engine{
		backend:  o.Backend,
		fsm:      fsm,
		rsm:      eng,
		blkCache: make(map[uint64]*cachedBlock),
		blkMax:   64,
	}, nil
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
	raw, err := json.Marshal(tsOp{Kind: "write", Series: series})
	if err != nil {
		return err
	}
	if _, _, err := e.rsm.Submit(ctx, requestID, raw); err != nil {
		return err
	}
	e.totalSamples.Add(count)
	return nil
}

// SealBlock compacts current hot samples into a delta-of-delta + XOR + zlib FTS1 immutable Block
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
		LabelBloom:  bloom,
	}
	e.putBlockCache(seqID, buildCachedBlock(series))
	opRaw, _ := json.Marshal(tsOp{Kind: "seal", Block: &meta})
	if _, _, err := e.rsm.Submit(ctx, e.nextReq("seal"), opRaw); err != nil {
		_ = e.backend.DeleteBlob(ctx, tier, seqID)
		return nil, err
	}
	_, _ = e.rsm.Checkpoint(ctx)
	e.totalBlocks.Add(1)
	return &meta, nil
}

func (e *Engine) putBlockCache(seqID uint64, cb *cachedBlock) {
	e.blkCacheMu.Lock()
	if len(e.blkCache) >= e.blkMax {
		clear(e.blkCache)
	}
	e.blkCache[seqID] = cb
	e.blkCacheMu.Unlock()
}

func (e *Engine) loadBlock(ctx context.Context, blk BlockMeta) (*cachedBlock, error) {
	e.blkCacheMu.RLock()
	if cb, ok := e.blkCache[blk.BlobSeqID]; ok {
		e.blkCacheMu.RUnlock()
		return cb, nil
	}
	e.blkCacheMu.RUnlock()

	raw, err := e.backend.ReadBlob(ctx, blk.Tier, blk.BlobSeqID)
	if err != nil {
		return nil, fmt.Errorf("read tsdb block %s (%s): %w", blk.BlockID, blk.Tier, err)
	}
	decoded, err := DecodeBlock(raw)
	if err != nil {
		return nil, err
	}
	cb := buildCachedBlock(decoded)
	e.putBlockCache(blk.BlobSeqID, cb)
	return cb, nil
}

// selectHeadCandidates uses the inverted postings index to narrow hot head series
// using the smallest matching "=" posting list before evaluating remaining matchers.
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

// QueryRange evaluates a PromQL-subset query over [startMS, endMS], merging sealed Cold EC
// FStore Blocks (pruned by time bounds + 512-bit Label Bloom Filter + decoded block cache)
// with live Hot Head samples accelerated by the inverted postings index.
func (e *Engine) QueryRange(ctx context.Context, expr string, startMS, endMS int64) ([]SeriesData, error) {
	pq, err := ParsePromQL(expr)
	if err != nil {
		return nil, err
	}

	merged := make(map[string]*SeriesData)
	var candidateBlocks []BlockMeta

	err = e.rsm.Read(ctx, func() error {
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

	// Load matching Cold/Hot sealed blocks from immutable cache or FStore.
	for _, blk := range candidateBlocks {
		cb, err := e.loadBlock(ctx, blk)
		if err != nil {
			return nil, err
		}
		var candIndices []int
		hasEq := false
		for _, m := range pq.Matchers {
			if m.Op == "=" {
				hasEq = true
				idxs := cb.postings[m.Name+"="+m.Value]
				if len(idxs) == 0 {
					candIndices = nil
					break
				}
				if candIndices == nil || len(idxs) < len(candIndices) {
					candIndices = idxs
				}
			}
		}
		visit := func(s SeriesData) {
			if !matchAll(s.Labels, pq.Matchers) {
				return
			}
			key := canonicalKey(s.Labels)
			for _, sp := range s.Samples {
				if sp.TimestampMS >= startMS && sp.TimestampMS <= endMS {
					sd := merged[key]
					if sd == nil {
						sd = &SeriesData{Labels: s.Labels}
						merged[key] = sd
					}
					sd.Samples = append(sd.Samples, sp)
				}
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
	return applyAgg(pq.Agg, result), nil
}

func applyAgg(agg string, series []SeriesData) []SeriesData {
	if len(series) == 0 {
		return nil
	}
	if agg == "rate" {
		out := make([]SeriesData, 0, len(series))
		for _, s := range series {
			if len(s.Samples) < 2 {
				continue
			}
			first := s.Samples[0]
			last := s.Samples[len(s.Samples)-1]
			dt := float64(last.TimestampMS-first.TimestampMS) / 1000.0
			if dt <= 0 {
				continue
			}
			dv := last.Value - first.Value
			if dv < 0 {
				dv = last.Value // counter reset
			}
			out = append(out, SeriesData{
				Labels:  s.Labels,
				Samples: []Sample{{TimestampMS: last.TimestampMS, Value: dv / dt}},
			})
		}
		return out
	}

	// Group samples by timestamp across matching series.
	byTS := make(map[int64][]float64)
	for _, s := range series {
		for _, sp := range s.Samples {
			byTS[sp.TimestampMS] = append(byTS[sp.TimestampMS], sp.Value)
		}
	}
	tsList := make([]int64, 0, len(byTS))
	for ts := range byTS {
		tsList = append(tsList, ts)
	}
	sort.Slice(tsList, func(i, j int) bool { return tsList[i] < tsList[j] })

	samples := make([]Sample, 0, len(tsList))
	for _, ts := range tsList {
		vals := byTS[ts]
		var v float64
		switch agg {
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
		}
		samples = append(samples, Sample{TimestampMS: ts, Value: v})
	}
	return []SeriesData{{Labels: map[string]string{"__agg__": agg}, Samples: samples}}
}

func (e *Engine) Blocks() []BlockMeta {
	e.fsm.mu.RLock()
	defer e.fsm.mu.RUnlock()
	return append([]BlockMeta(nil), e.fsm.blocks...)
}

func (e *Engine) TotalSamples() uint64 { return e.totalSamples.Load() }
func (e *Engine) TotalBlocks() uint64  { return e.totalBlocks.Load() }

func (e *Engine) Close(ctx context.Context) error { return e.rsm.Close(ctx) }
func (e *Engine) SimulateCrash()                  { e.rsm.SimulateCrash() }
