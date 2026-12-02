package outboundgroup

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"math/rand"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/metacubex/mihomo/component/ca"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"

	"github.com/metacubex/http"
)

const (
	reconnectProbeTimeout = 1200 * time.Millisecond
	defaultReconnectTTL   = 24 * time.Hour
)

// ReconnectOptions are device-local startup settings. Scope is a digest of
// the client's verified account, entitlements, and current network context.
type ReconnectOptions struct {
	Scope    string `yaml:"scope" json:"scope"`
	Group    string `yaml:"group" json:"group"`
	CacheDir string `yaml:"cache-dir" json:"cache-dir"`
	TTLHours int    `yaml:"ttl-hours" json:"ttl-hours"`
}

func (o ReconnectOptions) Valid() bool {
	decoded, err := hex.DecodeString(o.Scope)
	return err == nil && len(decoded) == sha256.Size && o.Group != "" &&
		filepath.IsAbs(o.CacheDir) && o.TTLHours >= 0 && o.TTLHours <= 168
}

const maxReconnectHistoryBytes = 1 << 20

type reconnectHistory map[string]C.DelayHistory

type reconnectState struct {
	ctx        context.Context
	path       string
	identities map[string]string
	verify     func(context.Context, C.Proxy, string) bool
	ttl        time.Duration
	mu         sync.Mutex
}

// PrepareReconnect runs before provider startup. It returns a persistence
// callback for completed health checks and normal shutdown.
func (u *URLTest) PrepareReconnect(ctx context.Context, options ReconnectOptions, identities map[string]string) (bool, func()) {
	key := sha256.Sum256([]byte(options.Scope + "\x00" + u.Name() + "\x00" + u.testUrl))
	state := &reconnectState{
		ctx: ctx, path: filepath.Join(options.CacheDir, hex.EncodeToString(key[:])+".json"),
		identities: identities, verify: verifyProxyReachability, ttl: defaultReconnectTTL,
	}
	if options.TTLHours != 0 {
		state.ttl = time.Duration(options.TTLHours) * time.Hour
	}
	return u.prepareReconnect(state), func() { u.saveReconnectHistory(state) }
}

func (u *URLTest) prepareReconnect(state *reconnectState) bool {
	started := time.Now()
	historyCount, candidateCount, probes, restored, reason := 0, 0, 0, false, "cache_miss"
	selectedID := "none"
	defer func() {
		log.Infoln("[Reconnect] history_hit=%t history_count=%d candidate_count=%d selected_node=%s restore_result=%t restore_ms=%d probe_count=%d full_probe_triggered=%t fallback_reason=%s",
			historyCount > 0, historyCount, candidateCount, selectedID, restored, time.Since(started).Milliseconds(), probes, !restored, reason)
	}()

	u.selectionMu.Lock()
	manual := u.selected != ""
	u.selectionMu.Unlock()
	if manual {
		reason = "manual_selection"
		return false
	}

	history, reason := readReconnectHistory(state.path)
	if reason != "" {
		return false
	}

	proxies := u.GetProxies(false)
	records := make(map[C.Proxy]C.DelayHistory)
	matched := false
	for _, proxy := range proxies {
		record, found := history[state.identities[proxy.Name()]]
		if !found {
			continue
		}
		matched = true
		if validReconnectSample(record, started, state.ttl) {
			records[proxy] = record
		}
	}
	historyCount = len(records)
	if historyCount == 0 {
		reason = "node_changed"
		if matched {
			reason = "cache_expired"
		}
		return false
	}
	pool := u.latencyPool(proxies, func(proxy C.Proxy) uint16 { return records[proxy].Delay })
	candidateCount = len(pool)
	if candidateCount == 0 {
		reason = "no_candidates"
		return false
	}

	proxy := pool[rand.Intn(candidateCount)]
	id := state.identities[proxy.Name()]
	selectedID = id
	if len(selectedID) > 12 {
		selectedID = selectedID[:12]
	}
	probes++
	ctx, cancel := context.WithTimeout(state.ctx, reconnectProbeTimeout)
	ok := state.verify(ctx, proxy, u.testUrl) && ctx.Err() == nil
	cancel()
	if !ok {
		reason = "validation_failed"
		if state.ctx.Err() == nil {
			delete(history, id)
			writeReconnectHistory(state.path, history)
		}
		return false
	}

	u.selectionMu.Lock()
	defer u.selectionMu.Unlock()
	if u.selected != "" || state.ctx.Err() != nil {
		reason = "selection_changed"
		return false
	}
	for candidate, record := range records {
		if restorer, ok := candidate.(interface {
			RestoreDelayHistory(string, C.DelayHistory)
		}); ok {
			restorer.RestoreDelayHistory(u.testUrl, record)
		}
	}
	u.fastNode = proxy
	restored, reason = true, "none"
	return true
}

func validReconnectSample(record C.DelayHistory, now time.Time, ttl time.Duration) bool {
	return record.Delay != 0 && record.Delay != 0xffff && !record.Time.After(now) && now.Sub(record.Time) < ttl
}

func (u *URLTest) saveReconnectHistory(state *reconnectState) {
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.ctx.Err() != nil {
		return
	}
	previous, _ := readReconnectHistory(state.path)
	history := make(reconnectHistory)
	now := time.Now()
	for _, proxy := range u.GetProxies(false) {
		id := state.identities[proxy.Name()]
		if id == "" {
			continue
		}
		observation := proxy.ExtraDelayHistories()[u.testUrl]
		samples := observation.History
		if len(samples) == 0 {
			if record := previous[id]; validReconnectSample(record, now, state.ttl) {
				history[id] = record
			}
			continue
		}
		if record := samples[len(samples)-1]; observation.Alive && validReconnectSample(record, now, state.ttl) {
			history[id] = record
		}
	}
	if writeReconnectHistory(state.path, history) {
		log.Debugln("[Reconnect] latency_history_cache_write records=%d", len(history))
	}
}

func readReconnectHistory(path string) (reconnectHistory, string) {
	file, err := os.Open(path)
	if os.IsNotExist(err) {
		return nil, "cache_miss"
	}
	if err != nil {
		return nil, "cache_unavailable"
	}
	defer file.Close()

	var history reconnectHistory
	body, err := io.ReadAll(io.LimitReader(file, maxReconnectHistoryBytes+1))
	if err != nil || len(body) > maxReconnectHistoryBytes || json.Unmarshal(body, &history) != nil || history == nil {
		return nil, "cache_invalid"
	}
	if len(history) == 0 {
		return nil, "cache_miss"
	}
	return history, ""
}

func writeReconnectHistory(path string, history reconnectHistory) bool {
	body, err := json.Marshal(history)
	if err != nil || len(body) > maxReconnectHistoryBytes {
		return false
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return false
	}
	file, err := os.CreateTemp(dir, ".pending-")
	if err != nil {
		return false
	}
	defer os.Remove(file.Name())
	_, err = file.Write(body)
	if err == nil {
		err = file.Sync()
	}
	closeErr := file.Close()
	return err == nil && closeErr == nil && os.Rename(file.Name(), path) == nil
}

func verifyProxyReachability(ctx context.Context, proxy C.Proxy, target string) bool {
	probeURL, err := url.Parse(target)
	if err != nil || probeURL.Scheme != "https" || probeURL.Hostname() == "" || probeURL.User != nil {
		return false
	}
	tlsConfig, err := ca.GetTLSConfig(ca.Option{})
	if err != nil {
		return false
	}
	transport := &http.Transport{
		TLSClientConfig:   tlsConfig,
		DisableKeepAlives: true,
		DialContext: func(ctx context.Context, _, address string) (net.Conn, error) {
			host, portString, err := net.SplitHostPort(address)
			if err != nil {
				return nil, err
			}
			port, err := strconv.ParseUint(portString, 10, 16)
			if err != nil {
				return nil, err
			}
			return proxy.DialContext(ctx, &C.Metadata{NetWork: C.TCP, Host: host, DstPort: uint16(port)})
		},
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{
		Transport:     transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return false
	}
	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	return resp.StatusCode == http.StatusNoContent
}
