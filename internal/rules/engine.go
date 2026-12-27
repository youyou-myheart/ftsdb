package rules

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/youyou-myheart/ftsdb/internal/tsdb"
)

// Rule defines either a Recording Rule (kind="record") or an Alerting Rule (kind="alert").
type Rule struct {
	Name         string            `json:"name"`
	Kind         string            `json:"kind"` // "alert" | "record"
	Expr         string            `json:"expr"`
	RecordMetric string            `json:"record_metric,omitempty"` // target __name__ for kind="record"
	Op           string            `json:"op,omitempty"`            // ">", ">=", "<", "<=", "=="
	Threshold    float64           `json:"threshold,omitempty"`
	ForMS        int64             `json:"for_ms,omitempty"`
	Labels       map[string]string `json:"labels,omitempty"`
	Annotations  map[string]string `json:"annotations,omitempty"`
	WebhookURL   string            `json:"webhook_url,omitempty"`
	Enabled      bool              `json:"enabled"`
}

// AlertInstance tracks one active (pending or firing) alert state.
type AlertInstance struct {
	RuleName      string            `json:"rule_name"`
	State         string            `json:"state"` // "pending" | "firing"
	Labels        map[string]string `json:"labels"`
	Annotations   map[string]string `json:"annotations,omitempty"`
	Value         float64           `json:"value"`
	ActiveSinceMS int64             `json:"active_since_ms"`
	FiredAtMS     int64             `json:"fired_at_ms,omitempty"`
}

// Engine evaluates Prometheus-style Recording & Alerting Rules against *tsdb.ShardedEngine
// and dispatches webhook notifications when alerts transition into firing state.
type Engine struct {
	ts     *tsdb.ShardedEngine
	client *http.Client

	mu     sync.RWMutex
	rules  map[string]Rule
	alerts map[string]*AlertInstance // ruleName|labelsKey -> alert

	evalsTotal  atomic.Uint64
	firesTotal  atomic.Uint64
	recordTotal atomic.Uint64
}

func New(ts *tsdb.ShardedEngine) *Engine {
	return &Engine{
		ts:     ts,
		client: &http.Client{Timeout: 5 * time.Second},
		rules:  make(map[string]Rule),
		alerts: make(map[string]*AlertInstance),
	}
}

func (e *Engine) UpsertRule(r Rule) error {
	if r.Name == "" || r.Expr == "" {
		return errors.New("rules: name and expr are required")
	}
	if r.Kind == "" {
		r.Kind = "alert"
	}
	if r.Kind == "alert" && r.Op == "" {
		r.Op = ">"
	}
	if r.Kind == "record" && r.RecordMetric == "" {
		return errors.New("rules: record_metric is required for recording rules")
	}
	if _, err := tsdb.ParsePromQL(r.Expr); err != nil {
		return fmt.Errorf("rules: invalid PromQL expr: %w", err)
	}
	e.mu.Lock()
	e.rules[r.Name] = r
	e.mu.Unlock()
	return nil
}

func (e *Engine) DeleteRule(name string) {
	e.mu.Lock()
	delete(e.rules, name)
	for k, al := range e.alerts {
		if al.RuleName == name {
			delete(e.alerts, k)
		}
	}
	e.mu.Unlock()
}

func (e *Engine) ListRules() []Rule {
	e.mu.RLock()
	defer e.mu.RUnlock()
	out := make([]Rule, 0, len(e.rules))
	for _, r := range e.rules {
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (e *Engine) ActiveAlerts() []AlertInstance {
	e.mu.RLock()
	defer e.mu.RUnlock()
	out := make([]AlertInstance, 0, len(e.alerts))
	for _, al := range e.alerts {
		cp := *al
		out = append(out, cp)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].RuleName < out[j].RuleName })
	return out
}

func compareVal(op string, val, thresh float64) bool {
	switch op {
	case ">":
		return val > thresh
	case ">=":
		return val >= thresh
	case "<":
		return val < thresh
	case "<=":
		return val <= thresh
	case "==":
		return val == thresh
	}
	return false
}

func alertKey(ruleName string, labels map[string]string) string {
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b bytes.Buffer
	b.WriteString(ruleName)
	for _, k := range keys {
		b.WriteByte('|')
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(labels[k])
	}
	return b.String()
}

// EvalOnce evaluates all enabled rules at nowMS and fires webhooks for newly firing alerts.
func (e *Engine) EvalOnce(ctx context.Context, nowMS int64) (firingCount int, recordedCount int) {
	if nowMS <= 0 {
		nowMS = time.Now().UnixMilli()
	}
	rules := e.ListRules()
	for _, r := range rules {
		if !r.Enabled {
			continue
		}
		e.evalsTotal.Add(1)
		series, err := e.ts.QueryInstant(ctx, r.Expr, nowMS)
		if err != nil {
			continue
		}
		switch r.Kind {
		case "record":
			var batch []tsdb.WriteSeries
			for _, s := range series {
				if len(s.Samples) == 0 {
					continue
				}
				lbls := make(map[string]string, len(s.Labels)+len(r.Labels)+1)
				for k, v := range s.Labels {
					lbls[k] = v
				}
				for k, v := range r.Labels {
					lbls[k] = v
				}
				lbls["__name__"] = r.RecordMetric
				batch = append(batch, tsdb.WriteSeries{
					Labels:  lbls,
					Samples: []tsdb.Sample{{TimestampMS: nowMS, Value: s.Samples[len(s.Samples)-1].Value}},
				})
			}
			if len(batch) > 0 && e.ts.Write(ctx, "", batch) == nil {
				recordedCount += len(batch)
				e.recordTotal.Add(uint64(len(batch)))
			}

		case "alert":
			seenKeys := make(map[string]bool)
			var newlyFiring []AlertInstance
			e.mu.Lock()
			for _, s := range series {
				if len(s.Samples) == 0 {
					continue
				}
				val := s.Samples[len(s.Samples)-1].Value
				if !compareVal(r.Op, val, r.Threshold) {
					continue
				}
				lbls := make(map[string]string, len(s.Labels)+len(r.Labels)+1)
				for k, v := range s.Labels {
					lbls[k] = v
				}
				for k, v := range r.Labels {
					lbls[k] = v
				}
				lbls["alertname"] = r.Name
				ak := alertKey(r.Name, lbls)
				seenKeys[ak] = true
				cur := e.alerts[ak]
				if cur == nil {
					cur = &AlertInstance{
						RuleName:      r.Name,
						State:         "pending",
						Labels:        lbls,
						Annotations:   r.Annotations,
						Value:         val,
						ActiveSinceMS: nowMS,
					}
					e.alerts[ak] = cur
				}
				cur.Value = val
				if cur.State != "firing" && (nowMS-cur.ActiveSinceMS) >= r.ForMS {
					cur.State = "firing"
					cur.FiredAtMS = nowMS
					newlyFiring = append(newlyFiring, *cur)
					e.firesTotal.Add(1)
				}
				if cur.State == "firing" {
					firingCount++
				}
			}
			// Resolve alerts that are no longer triggered
			for k, al := range e.alerts {
				if al.RuleName == r.Name && !seenKeys[k] {
					delete(e.alerts, k)
				}
			}
			e.mu.Unlock()

			if r.WebhookURL != "" && len(newlyFiring) > 0 {
				e.notifyWebhook(ctx, r.WebhookURL, newlyFiring)
			}
		}
	}
	return firingCount, recordedCount
}

func (e *Engine) notifyWebhook(ctx context.Context, webhookURL string, alerts []AlertInstance) {
	body, _ := json.Marshal(map[string]any{"status": "firing", "alerts": alerts})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, webhookURL, bytes.NewReader(body))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := e.client.Do(req)
	if err == nil {
		_ = resp.Body.Close()
	}
}

func (e *Engine) Start(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 15 * time.Second
	}
	go func() {
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				e.EvalOnce(ctx, time.Now().UnixMilli())
			}
		}
	}()
}

func (e *Engine) TotalEvaluations() uint64 { return e.evalsTotal.Load() }
func (e *Engine) TotalFires() uint64       { return e.firesTotal.Load() }
