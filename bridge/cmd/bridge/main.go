package main

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"gopkg.in/yaml.v3"
)

//
// ------------------- minimal OTLP structs -------------------
type AnyVal struct {
	StringValue *string  `json:"stringValue,omitempty"`
	DoubleValue *float64 `json:"doubleValue,omitempty"`
}
type KeyValue struct {
	Key   string `json:"key"`
	Value AnyVal `json:"value"`
}

func SV(s string) AnyVal { return AnyVal{StringValue: &s} }

type Resource struct{ Attributes []KeyValue `json:"attributes"` }
type Scope struct{ Name string `json:"name"` }

type NumberDataPoint struct {
	Attributes   []KeyValue `json:"attributes,omitempty"`
	TimeUnixNano string     `json:"timeUnixNano"`
	AsDouble     float64    `json:"asDouble"`
}
type Gauge struct{ DataPoints []NumberDataPoint `json:"dataPoints"` }
type Sum struct {
	IsMonotonic            bool              `json:"isMonotonic"`
	AggregationTemporality string            `json:"aggregationTemporality"`
	DataPoints             []NumberDataPoint `json:"dataPoints"`
}
type Metric struct {
	Name  string  `json:"name"`
	Unit  string  `json:"unit,omitempty"`
	Gauge *Gauge  `json:"gauge,omitempty"`
	Sum   *Sum    `json:"sum,omitempty"`
}
type ScopeMetrics struct {
	Scope   Scope    `json:"scope"`
	Metrics []Metric `json:"metrics"`
}
type ResourceMetrics struct {
	Resource     Resource       `json:"resource"`
	ScopeMetrics []ScopeMetrics `json:"scopeMetrics"`
}
type MetricsEnvelope struct{ ResourceMetrics []ResourceMetrics `json:"resourceMetrics"` }

//
// ------------------- env + helpers -------------------
type Config struct {
	CollectorURL   string
	BatchEnabled   bool
	BatchMaxItems  int
	BatchMaxMillis int
}

func getenv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
func getenvBool(k string, def bool) bool {
	v := strings.ToLower(strings.TrimSpace(os.Getenv(k)))
	if v == "" {
		return def
	}
	return v == "1" || v == "true" || v == "yes"
}
func getenvInt(k string, def int) int {
	if s := strings.TrimSpace(os.Getenv(k)); s != "" {
		if i, err := strconv.Atoi(s); err == nil {
			return i
		}
	}
	return def
}
func loadEnvConfig() Config {
	return Config{
		CollectorURL:   getenv("COLLECTOR_OTLP_HTTP_URL", "http://otel-collector:4318"),
		BatchEnabled:   getenvBool("BATCH_ENABLED", true),
		BatchMaxItems:  getenvInt("BATCH_MAX_ITEMS", 200),
		BatchMaxMillis: getenvInt("BATCH_MAX_MILLIS", 200),
	}
}
func nsNow() string { return strconv.FormatInt(time.Now().UTC().UnixNano(), 10) }
func toString(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case float64:
		return strconv.FormatFloat(t, 'f', -1, 64)
	case int:
		return strconv.Itoa(t)
	case json.Number:
		return t.String()
	case bool:
		if t {
			return "true"
		}
		return "false"
	default:
		return ""
	}
}
func toKVsStr(m map[string]string) []KeyValue {
	kvs := make([]KeyValue, 0, len(m))
	for k, v := range m {
		val := v
		kvs = append(kvs, KeyValue{Key: k, Value: SV(val)})
	}
	return kvs
}
func toKVs(m map[string]any) []KeyValue {
	kvs := make([]KeyValue, 0, len(m))
	for k, v := range m {
		kvs = append(kvs, KeyValue{Key: k, Value: SV(toString(v))})
	}
	return kvs
}

//
// ------------------- config with profiles -------------------
type FileConfig struct {
	Allowlist     []string          `yaml:"allowlist"`
	Blocklist     []string          `yaml:"blocklist"`
	SumFields     []string          `yaml:"sum_fields"`
	Units         map[string]string `yaml:"units"`
	RowTimeFields []string          `yaml:"row_time_fields"`
	RowAttributes []string          `yaml:"row_attributes"`
	Limits        struct {
		MaxMetricsPerRow int            `yaml:"max_metrics_per_row"`
		MaxAttrValues    map[string]int `yaml:"max_attr_values"`
	} `yaml:"limits"`

	// New: profiles and default profile
	Profiles map[string]FileConfig `yaml:"profiles"`
	Default  *FileConfig           `yaml:"default"`
}

type compiledSet struct {
	allow []*regexp.Regexp
	block []*regexp.Regexp
	sum   []*regexp.Regexp
	units map[string]string

	rowTimeFields    []string
	rowAttrs         []string
	maxMetricsPerRow int
	maxAttrValues    map[string]int
}

type compiledProfile struct {
	pattern *regexp.Regexp // matches sourceType or path
	set     compiledSet
}

type RuntimeConfig struct {
	top     compiledSet      // top-level defaults
	def     *compiledSet     // default profile, if provided
	profs   []compiledProfile // compiled profiles (regex)
	discOn  bool
	discMet string
}

var (
	rtMu sync.RWMutex
	rt   RuntimeConfig
)

func compileList(list []string) []*regexp.Regexp {
	var out []*regexp.Regexp
	for _, s := range list {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		if re, err := regexp.Compile(s); err == nil {
			out = append(out, re)
		}
	}
	return out
}

func compileSet(in FileConfig) compiledSet {
	return compiledSet{
		allow:            compileList(in.Allowlist),
		block:            compileList(in.Blocklist),
		sum:              compileList(in.SumFields),
		units:            in.Units,
		rowTimeFields:    in.RowTimeFields,
		rowAttrs:         in.RowAttributes,
		maxMetricsPerRow: in.Limits.MaxMetricsPerRow,
		maxAttrValues:    in.Limits.MaxAttrValues,
	}
}

func loadRuntimeConfig(path string) (RuntimeConfig, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return RuntimeConfig{}, err
	}
	var fc FileConfig
	if err := yaml.Unmarshal(b, &fc); err != nil {
		return RuntimeConfig{}, err
	}
	rc := RuntimeConfig{
		top: compileSet(fc),
		// discovery settings piggyback on units for simplicity (or add explicit section if you prefer)
		discOn:  true,
		discMet: "zcdp_bridge_seen_columns",
	}

	// default profile
	if fc.Default != nil {
		def := compileSet(*fc.Default)
		rc.def = &def
	}

	// compile profiles (keys are regex patterns; values are FileConfig overrides)
	for pat, pf := range fc.Profiles {
		re, err := regexp.Compile(pat)
		if err != nil {
			log.Printf("config: skipping bad profile regex %q: %v", pat, err)
			continue
		}
		rc.profs = append(rc.profs, compiledProfile{pattern: re, set: compileSet(pf)})
	}
	return rc, nil
}

// resolve the active set for a given sourceType / path
func (rc RuntimeConfig) resolve(sourceType, path string) compiledSet {
	// try profiles by sourceType first
	for _, p := range rc.profs {
		if sourceType != "" && p.pattern.MatchString(sourceType) {
			return p.set
		}
	}
	// then by path
	for _, p := range rc.profs {
		if path != "" && p.pattern.MatchString(path) {
			return p.set
		}
	}
	// default profile
	if rc.def != nil {
		return *rc.def
	}
	// top-level
	return rc.top
}

//
// ------------------- discovery (seen columns) -------------------
var (
	seenMu      sync.Mutex
	seenColumns = map[string]uint64{}
)

func noteSeen(col string) {
	rtMu.RLock()
	on := rt.discOn
	rtMu.RUnlock()
	if !on {
		return
	}
	seenMu.Lock()
	seenColumns[col]++
	seenMu.Unlock()
}

func flushDiscovery(ctx context.Context, post func(context.Context, string, any) error, collector string, resource map[string]string) {
	rtMu.RLock()
	if !rt.discOn {
		rtMu.RUnlock()
		return
	}
	name := rt.discMet
	rtMu.RUnlock()

	seenMu.Lock()
	snap := make(map[string]uint64, len(seenColumns))
	for k, v := range seenColumns {
		snap[k] = v
	}
	seenMu.Unlock()

	now := nsNow()
	dps := make([]NumberDataPoint, 0, len(snap))
	for col, cnt := range snap {
		dps = append(dps, NumberDataPoint{
			Attributes:   []KeyValue{{Key: "column", Value: SV(col)}},
			TimeUnixNano: now,
			AsDouble:     float64(cnt),
		})
	}

	env := MetricsEnvelope{
		ResourceMetrics: []ResourceMetrics{{
			Resource: Resource{Attributes: toKVsStr(resource)},
			ScopeMetrics: []ScopeMetrics{{
				Scope:   Scope{Name: "zcdp.bridge"},
				Metrics: []Metric{{Name: name, Gauge: &Gauge{DataPoints: dps}}},
			}},
		}},
	}
	_ = post(ctx, collector+"/v1/metrics", env)
}

//
// ------------------- timestamp inference (generic) -------------------
func timeZoneToLoc(offset string) *time.Location {
	if len(offset) == 5 && (offset[0] == '+' || offset[0] == '-') {
		hh, _ := strconv.Atoi(offset[1:3])
		mm, _ := strconv.Atoi(offset[3:5])
		sign := 1
		if offset[0] == '-' {
			sign = -1
		}
		sec := sign * (hh*3600 + mm*60)
		return time.FixedZone("payloadTZ", sec)
	}
	return time.UTC
}

func parseCombinedTS(s string, loc *time.Location) (time.Time, bool) {
	s = strings.TrimSpace(s)
	if s == "" {
		return time.Time{}, false
	}
	layouts := []string{
		"2006-01-02 15:04:05.000000",
		"2006-01-02 15:04:05.000",
		"2006-01-02 15:04:05",
		time.RFC3339Nano,
		time.RFC3339,
	}
	for _, l := range layouts {
		if t, err := time.ParseInLocation(l, s, loc); err == nil {
			return t, true
		}
	}
	if m := regexp.MustCompile(`^(\d{4}-\d{2}-\d{2})\s+(\d{2}:\d{2}:\d{2}):(\d{2})$`).FindStringSubmatch(s); len(m) == 4 {
		base := m[1] + " " + m[2]
		if t, err := time.ParseInLocation("2006-01-02 15:04:05", base, loc); err == nil {
			cc, _ := strconv.Atoi(m[3])
			return t.Add(time.Duration(cc) * 10 * time.Millisecond), true
		}
	}
	return time.Time{}, false
}
func parseDateOnly(s string, loc *time.Location) (time.Time, bool) {
	s = strings.TrimSpace(s)
	if s == "" {
		return time.Time{}, false
	}
	if t, err := time.ParseInLocation("2006-01-02", s, loc); err == nil {
		return t, true
	}
	return time.Time{}, false
}
func parseTimeOnly(s string, loc *time.Location) (time.Duration, bool) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, false
	}
	if m := regexp.MustCompile(`^(\d{2}):(\d{2}):(\d{2}):(\d{2})$`).FindStringSubmatch(s); len(m) == 5 {
		hh, _ := strconv.Atoi(m[1])
		mm, _ := strconv.Atoi(m[2])
		ss, _ := strconv.Atoi(m[3])
		cc, _ := strconv.Atoi(m[4])
		d := time.Duration(hh)*time.Hour + time.Duration(mm)*time.Minute + time.Duration(ss)*time.Second + time.Duration(cc)*10*time.Millisecond
		return d, true
	}
	layouts := []string{
		"15:04:05.000000",
		"15:04:05.000",
		"15:04:05",
	}
	for _, l := range layouts {
		if t, err := time.ParseInLocation(l, s, loc); err == nil {
			d := time.Duration(t.Hour())*time.Hour + time.Duration(t.Minute())*time.Minute + time.Duration(t.Second())*time.Second + time.Duration(t.Nanosecond())
			return d, true
		}
	}
	return 0, false
}
func guessTimestampNS(row map[string]string, tzOffset string, rowTimePrefs []string) string {
	loc := timeZoneToLoc(tzOffset)

	for _, k := range rowTimePrefs {
		if v := strings.TrimSpace(row[k]); v != "" {
			if t, ok := parseCombinedTS(v, loc); ok {
				ns := t.UTC().UnixNano()
				if ns >= 0 {
					return strconv.FormatInt(ns, 10)
				}
				return nsNow()
			}
		}
	}

	var combinedKeys, dateKeys, timeKeys []string
	for name := range row {
		u := strings.ToUpper(strings.TrimSpace(name))
		switch {
		case strings.Contains(u, "TIMESTAMP"),
			strings.Contains(u, "TIME_STAMP"),
			strings.Contains(u, "DATETIME"),
			strings.Contains(u, "DATE_TIME"),
			strings.Contains(u, "DTTM"),
			strings.Contains(u, "IET"),
			strings.Contains(u, "TST"),
			strings.Contains(u, "TS"):
			combinedKeys = append(combinedKeys, name)
		case strings.Contains(u, "DATE"),
			strings.Contains(u, "DTE"),
			strings.Contains(u, "DAT"):
			dateKeys = append(dateKeys, name)
		case strings.Contains(u, "TIME"),
			strings.Contains(u, "TME"),
			strings.Contains(u, "TIM"),
			strings.Contains(u, "TOD"),
			strings.Contains(u, "ETM"),
			strings.Contains(u, "STI"),
			strings.Contains(u, "END"):
			timeKeys = append(timeKeys, name)
		}
	}

	for _, k := range combinedKeys {
		if v := strings.TrimSpace(row[k]); v != "" {
			if t, ok := parseCombinedTS(v, loc); ok {
				ns := t.UTC().UnixNano()
				if ns >= 0 {
					return strconv.FormatInt(ns, 10)
				}
				return nsNow()
			}
		}
	}

	for _, dk := range dateKeys {
		dv := strings.TrimSpace(row[dk])
		if dv == "" {
			continue
		}
		dateOnly, okDate := parseDateOnly(dv, loc)
		if !okDate {
			continue
		}
		for _, tk := range timeKeys {
			tv := strings.TrimSpace(row[tk])
			if tv == "" {
				continue
			}
			if d, ok := parseTimeOnly(tv, loc); ok {
				t := dateOnly.Add(d)
				ns := t.UTC().UnixNano()
				if ns >= 0 {
					return strconv.FormatInt(ns, 10)
				}
				return nsNow()
			}
			if t, ok := parseCombinedTS(tv, loc); ok {
				ns := t.UTC().UnixNano()
				if ns >= 0 {
					return strconv.FormatInt(ns, 10)
				}
				return nsNow()
			}
		}
	}
	return nsNow()
}

//
// ------------------- mapping + batching -------------------
func anyMatch(res []*regexp.Regexp, s string) bool {
	for _, r := range res {
		if r.MatchString(s) {
			return true
		}
	}
	return false
}

type batcher struct {
	enabled    bool
	maxItems   int
	maxMillis  int
	mu         sync.Mutex
	metrics    []MetricsEnvelope
	flush      func(ctx context.Context, mets []MetricsEnvelope)
}

func newBatcher(enabled bool, maxItems, maxMillis int, flush func(context.Context, []MetricsEnvelope)) *batcher {
	b := &batcher{enabled: enabled, maxItems: maxItems, maxMillis: maxMillis, flush: flush}
	if enabled {
		go func() {
			t := time.NewTicker(time.Duration(maxMillis) * time.Millisecond)
			defer t.Stop()
			for range t.C {
				b.tryFlush(context.Background(), true)
			}
		}()
	}
	return b
}
func (b *batcher) addMetric(ctx context.Context, env MetricsEnvelope) {
	if !b.enabled {
		b.flush(ctx, []MetricsEnvelope{env})
		return
	}
	b.mu.Lock()
	b.metrics = append(b.metrics, env)
	should := len(b.metrics) >= b.maxItems
	b.mu.Unlock()
	if should {
		b.tryFlush(ctx, false)
	}
}
func (b *batcher) tryFlush(ctx context.Context, periodic bool) {
	b.mu.Lock()
	mets := b.metrics
	if len(mets) == 0 {
		b.mu.Unlock()
		return
	}
	b.metrics = nil
	b.mu.Unlock()
	b.flush(ctx, mets)
}

func postJSON(ctx context.Context, url string, v any) error {
	buf, _ := json.Marshal(v)
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(buf))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("collector responded %s", resp.Status)
	}
	return nil
}

func mapZcdpMetric(payload map[string]any, defaultRes map[string]string) (MetricsEnvelope, error) {
	// envelope resource enrichment
	envRes := map[string]string{
		"service.name":           "zcdp",
		"telemetry.sdk.language": "bridge",
		"source":                 "zcdp_http",
		"host.name":              toString(payload["host"]),
		"systemName":             toString(payload["systemName"]),
		"sysplexName":            toString(payload["sysplexName"]),
		"path":                   toString(payload["path"]),
		"sourceType":             toString(payload["sourceType"]),
		"sourceName":             toString(payload["sourceName"]),
	}
	for k, v := range envRes {
		if v != "" {
			defaultRes[k] = v
		}
	}

	// select profile
	sourceType := toString(payload["sourceType"])
	path := toString(payload["path"])

	rtMu.RLock()
	active := rt.resolve(sourceType, path)
	rtMu.RUnlock()

	rawMsg, ok := payload["message"].([]any)
	if !ok || len(rawMsg) < 2 {
		return MetricsEnvelope{}, errors.New("message must be array [header, row1, ...]")
	}
	// parse header + rows (CSV)
	var rows []string
	for _, it := range rawMsg {
		if s, ok := it.(string); ok {
			rows = append(rows, s)
		}
	}
	if len(rows) < 2 {
		return MetricsEnvelope{}, errors.New("no data rows")
	}

	parseLine := func(line string) ([]string, error) {
		r := csv.NewReader(strings.NewReader(line))
		r.FieldsPerRecord = -1
		return r.Read()
	}
	header, err := parseLine(rows[0])
	if err != nil {
		return MetricsEnvelope{}, fmt.Errorf("bad header: %w", err)
	}

	// accumulate metrics by name to avoid duplicates
	byName := map[string]*Metric{}

	getOrMake := func(name, unit string, isSum bool) *Metric {
		if m := byName[name]; m != nil {
			return m
		}
		if isSum {
			byName[name] = &Metric{
				Name: name, Unit: unit,
				Sum: &Sum{IsMonotonic: true, AggregationTemporality: "AGGREGATION_TEMPORALITY_CUMULATIVE"},
			}
		} else {
			byName[name] = &Metric{
				Name: name, Unit: unit,
				Gauge: &Gauge{},
			}
		}
		return byName[name]
	}

	tz := toString(payload["timeZone"])

	for _, line := range rows[1:] {
		cells, err := parseLine(line)
		if err != nil {
			continue
		}
		row := map[string]string{}
		for i, name := range header {
			if i < len(cells) {
				row[strings.TrimSpace(name)] = strings.TrimSpace(cells[i])
			}
		}

		// attributes
		rowAttrs := map[string]any{}
		for _, k := range active.rowAttrs {
			if v := row[k]; v != "" {
				rowAttrs[k] = v
			}
		}
		tsNS := guessTimestampNS(row, tz, active.rowTimeFields)

		emitted := 0
		for col, val := range row {
			nv := strings.TrimSpace(val)
			if nv == "" {
				noteSeen(col)
				continue
			}
			// selection
			if len(active.allow) > 0 && !anyMatch(active.allow, col) {
				noteSeen(col)
				continue
			}
			if anyMatch(active.block, col) {
				noteSeen(col)
				continue
			}

			// numeric parse (scientific notation supported)
			s := strings.TrimLeft(nv, "+")
			f, err := strconv.ParseFloat(s, 64)
			if err != nil {
				noteSeen(col)
				continue
			}

			// unit + sum/gauge
			unit := active.units[col]
			isSum := anyMatch(active.sum, col)

			dp := NumberDataPoint{
				Attributes:   toKVs(rowAttrs),
				TimeUnixNano: tsNS,
				AsDouble:     f,
			}
			m := getOrMake(col, unit, isSum)
			if m.Gauge != nil {
				m.Gauge.DataPoints = append(m.Gauge.DataPoints, dp)
			} else {
				m.Sum.DataPoints = append(m.Sum.DataPoints, dp)
			}

			emitted++
			if active.maxMetricsPerRow > 0 && emitted >= active.maxMetricsPerRow {
				break
			}
			noteSeen(col)
		}
	}

	metrics := make([]Metric, 0, len(byName))
	for _, m := range byName {
		metrics = append(metrics, *m)
	}

	env := MetricsEnvelope{
		ResourceMetrics: []ResourceMetrics{{
			Resource: Resource{Attributes: toKVsStr(defaultRes)},
			ScopeMetrics: []ScopeMetrics{{
				Scope:   Scope{Name: "zcdp.bridge"},
				Metrics: metrics,
			}},
		}},
	}
	return env, nil
}

//
// ------------------- HTTP server -------------------
func main() {
	envCfg := loadEnvConfig()

	// load config + profiles
	cfgPath := getenv("BRIDGE_CONFIG_PATH", "/app/bridge-config.yaml")
	if rc, err := loadRuntimeConfig(cfgPath); err == nil {
		rtMu.Lock()
		rt = rc
		rtMu.Unlock()
		log.Printf("loaded runtime config with %d profile(s)", len(rc.profs))
	} else {
		log.Printf("no runtime config loaded (%v); using built-ins/env only", err)
	}
	// hot-reload on SIGHUP
	go func() {
		ch := make(chan os.Signal, 1)
		signal.Notify(ch, syscall.SIGHUP)
		for range ch {
			if rc, err := loadRuntimeConfig(cfgPath); err == nil {
				rtMu.Lock()
				rt = rc
				rtMu.Unlock()
				log.Printf("reloaded %s (profiles=%d)", cfgPath, len(rc.profs))
			} else {
				log.Printf("reload failed: %v", err)
			}
		}
	}()

	log.Printf("Starting zCDP→OTLP bridge on :8080 (collector: %s)", envCfg.CollectorURL)

	// periodic discovery flush
	go func() {
		t := time.NewTicker(60 * time.Second)
		defer t.Stop()
		for range t.C {
			flushDiscovery(context.Background(), postJSON, envCfg.CollectorURL, map[string]string{"service.name": "zcdp-bridge"})
		}
	}()

	// batching
	b := newBatcher(envCfg.BatchEnabled, envCfg.BatchMaxItems, envCfg.BatchMaxMillis, func(ctx context.Context, mets []MetricsEnvelope) {
		for _, me := range mets {
			if err := postJSON(ctx, envCfg.CollectorURL+"/v1/metrics", me); err != nil {
				log.Printf("post metrics failed: %v", err)
			}
		}
	})

	http.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	http.HandleFunc("/ingest/metrics", func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		dec := json.NewDecoder(r.Body)
		dec.UseNumber()

		var anyPayload any
		if err := dec.Decode(&anyPayload); err != nil {
			http.Error(w, "invalid json", http.StatusBadRequest)
			return
		}
		ctx := r.Context()
		count := 0

		switch t := anyPayload.(type) {
		case []any:
			for _, item := range t {
				m, ok := item.(map[string]any)
				if !ok {
					continue
				}
				if env, err := mapZcdpMetric(m, map[string]string{}); err == nil {
					b.addMetric(ctx, env)
					count++
				}
			}
		case map[string]any:
			if env, err := mapZcdpMetric(t, map[string]string{}); err == nil {
				b.addMetric(ctx, env)
				count = 1
			} else {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
		default:
			http.Error(w, "unsupported json shape", http.StatusBadRequest)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"accepted": count})
	})

	s := &http.Server{Addr: ":8080", ReadHeaderTimeout: 5 * time.Second}
	log.Fatal(s.ListenAndServe())
}
