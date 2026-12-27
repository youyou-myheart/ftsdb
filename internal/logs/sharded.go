package logs

import (
	"context"
	"fmt"
	"hash/fnv"
	"sort"
	"sync"

	"github.com/youyou-myheart/fstore-rsm/pkg/authority"
)

// ShardedLogEngine distributes log streams across N independent RSM log shards
// with parallel Scatter-Gather LogQL evaluation and Grafana Loki metadata discovery.
type ShardedLogEngine struct {
	shards []*Engine
}

func OpenSharded(ctx context.Context, numShards int, base Options, authFactory func(domain string) (authority.Authority, error)) (*ShardedLogEngine, error) {
	if numShards <= 0 {
		numShards = 1
	}
	prefix := base.Domain
	if prefix == "" {
		prefix = "ftsdb-logs"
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
	return &ShardedLogEngine{shards: shards}, nil
}

func (se *ShardedLogEngine) shardFor(labels map[string]string) int {
	if len(se.shards) == 1 {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(streamKey(labels)))
	return int(h.Sum32() % uint32(len(se.shards)))
}

func (se *ShardedLogEngine) Push(ctx context.Context, requestID string, streams []LogStream) error {
	if len(se.shards) == 1 {
		return se.shards[0].Push(ctx, requestID, streams)
	}
	buckets := make([][]LogStream, len(se.shards))
	for _, s := range streams {
		idx := se.shardFor(s.Labels)
		buckets[idx] = append(buckets[idx], s)
	}
	var wg sync.WaitGroup
	var errMu sync.Mutex
	var firstErr error
	for i, batch := range buckets {
		if len(batch) == 0 {
			continue
		}
		wg.Add(1)
		go func(idx int, b []LogStream) {
			defer wg.Done()
			rid := ""
			if requestID != "" {
				rid = fmt.Sprintf("%s-ls%d", requestID, idx)
			}
			if err := se.shards[idx].Push(ctx, rid, b); err != nil {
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

func (se *ShardedLogEngine) Query(ctx context.Context, selector map[string]string, contains string, startNS, endNS int64, limit int) ([]LogStream, error) {
	if len(se.shards) == 1 {
		return se.shards[0].Query(ctx, selector, contains, startNS, endNS, limit)
	}
	parts := make([][]LogStream, len(se.shards))
	var wg sync.WaitGroup
	var errMu sync.Mutex
	var firstErr error
	for i, sh := range se.shards {
		wg.Add(1)
		go func(idx int, e *Engine) {
			defer wg.Done()
			res, err := e.Query(ctx, selector, contains, startNS, endNS, limit)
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
	var out []LogStream
	for _, p := range parts {
		out = append(out, p...)
	}
	return out, nil
}

func (se *ShardedLogEngine) QueryLogQL(ctx context.Context, expr string, startNS, endNS int64, limit int) ([]LogStream, int, error) {
	if len(se.shards) == 1 {
		return se.shards[0].QueryLogQL(ctx, expr, startNS, endNS, limit)
	}
	parts := make([][]LogStream, len(se.shards))
	counts := make([]int, len(se.shards))
	var wg sync.WaitGroup
	var errMu sync.Mutex
	var firstErr error
	for i, sh := range se.shards {
		wg.Add(1)
		go func(idx int, e *Engine) {
			defer wg.Done()
			res, cnt, err := e.QueryLogQL(ctx, expr, startNS, endNS, limit)
			if err != nil {
				errMu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				errMu.Unlock()
				return
			}
			parts[idx] = res
			counts[idx] = cnt
		}(i, sh)
	}
	wg.Wait()
	if firstErr != nil {
		return nil, 0, firstErr
	}
	var out []LogStream
	total := 0
	for i, p := range parts {
		out = append(out, p...)
		total += counts[i]
	}
	return out, total, nil
}

func (e *Engine) LabelNames(ctx context.Context) ([]string, error) {
	seen := make(map[string]struct{})
	var chunks []LogChunkMeta
	if err := e.rsm.Read(ctx, func() error {
		e.fsm.mu.RLock()
		defer e.fsm.mu.RUnlock()
		for _, s := range e.fsm.hot {
			for k := range s.Labels {
				seen[k] = struct{}{}
			}
		}
		chunks = append(chunks, e.fsm.chunks...)
		return nil
	}); err != nil {
		return nil, err
	}
	for _, c := range chunks {
		if cc, err := e.loadChunk(ctx, c); err == nil {
			for _, s := range cc.streams {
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

func (e *Engine) LabelValues(ctx context.Context, name string) ([]string, error) {
	seen := make(map[string]struct{})
	var chunks []LogChunkMeta
	if err := e.rsm.Read(ctx, func() error {
		e.fsm.mu.RLock()
		defer e.fsm.mu.RUnlock()
		for _, s := range e.fsm.hot {
			if v, ok := s.Labels[name]; ok {
				seen[v] = struct{}{}
			}
		}
		chunks = append(chunks, e.fsm.chunks...)
		return nil
	}); err != nil {
		return nil, err
	}
	for _, c := range chunks {
		if cc, err := e.loadChunk(ctx, c); err == nil {
			for _, s := range cc.streams {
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

func (se *ShardedLogEngine) LabelNames(ctx context.Context) ([]string, error) {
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

func (se *ShardedLogEngine) LabelValues(ctx context.Context, name string) ([]string, error) {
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

func (se *ShardedLogEngine) SealAll(ctx context.Context, coldTier bool) ([]*LogChunkMeta, error) {
	var out []*LogChunkMeta
	for _, sh := range se.shards {
		ch, err := sh.SealChunk(ctx, coldTier)
		if err != nil {
			return out, err
		}
		if ch != nil {
			out = append(out, ch)
		}
	}
	return out, nil
}

func (se *ShardedLogEngine) EnforceRetentionAll(ctx context.Context) (int, error) {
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

func (se *ShardedLogEngine) TotalLines() uint64 {
	var t uint64
	for _, sh := range se.shards {
		t += sh.TotalLines()
	}
	return t
}

func (se *ShardedLogEngine) CacheHits() uint64 {
	var t uint64
	for _, sh := range se.shards {
		t += sh.CacheStats().Hits
	}
	return t
}

func (se *ShardedLogEngine) Close(ctx context.Context) error {
	var first error
	for _, sh := range se.shards {
		if err := sh.Close(ctx); err != nil && first == nil {
			first = err
		}
	}
	return first
}
