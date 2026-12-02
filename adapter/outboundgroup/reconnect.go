package outboundgroup

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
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

type reconnectRecord struct {
	NodeID      string    `json:"node_id"`
	ValidatedAt time.Time `json:"validated_at"`
}

type reconnectState struct {
	ctx        context.Context
	path       string
	identities map[string]string
	verify     func(context.Context, C.Proxy, string) bool
	probing    bool
	lastID     string
	lastProbe  time.Time
	lastOK     bool
}

// PrepareReconnect runs while the tunnel is loading, before provider startup.
// A successful restore seeds automatic selection without fixing the group.
func (u *URLTest) PrepareReconnect(ctx context.Context, options ReconnectOptions, identities map[string]string) bool {
	key := sha256.Sum256([]byte(options.Scope + "\x00" + u.Name()))
	state := &reconnectState{
		ctx: ctx, path: filepath.Join(options.CacheDir, hex.EncodeToString(key[:])+".json"),
		identities: identities, verify: verifyProxyReachability,
	}
	return u.prepareReconnect(state, options.TTLHours)
}

func (u *URLTest) prepareReconnect(state *reconnectState, ttlHours int) bool {
	started := time.Now()
	hit, probes, restored, reason := false, 0, false, "cache_miss"
	defer func() {
		log.Infoln("[Reconnect] last_server_cache_hit=%t restore_result=%t restore_ms=%d probe_count=%d full_probe_triggered=%t fallback_reason=%s",
			hit, restored, time.Since(started).Milliseconds(), probes, !restored, reason)
	}()

	u.selectionMu.Lock()
	if u.selected != "" {
		u.selectionMu.Unlock()
		reason = "manual_selection"
		return false
	}
	u.reconnect = state
	u.selectionMu.Unlock()

	record, reason := readReconnectRecord(state.path, ttlHours, started)
	if reason != "" {
		return false
	}
	hit = true
	reason = "node_changed"
	for _, proxy := range u.GetProxies(false) {
		if state.identities[proxy.Name()] != record.NodeID {
			continue
		}

		probes++
		ctx, cancel := context.WithTimeout(state.ctx, reconnectProbeTimeout)
		ok := state.verify(ctx, proxy, u.testUrl) && ctx.Err() == nil
		cancel()
		if !ok {
			reason = "validation_failed"
			return false
		}

		u.selectionMu.Lock()
		defer u.selectionMu.Unlock()
		if u.selected != "" || state.ctx.Err() != nil {
			reason = "selection_changed"
			return false
		}
		u.fastNode = proxy
		state.lastID, state.lastProbe, state.lastOK = record.NodeID, started, true
		writeReconnectRecord(state.path, reconnectRecord{NodeID: record.NodeID, ValidatedAt: time.Now()})
		restored = true
		reason = "none"
		return true
	}
	return false
}

// Only qualify the active automatic node, after it has carried a dial. A
// separate HTTPS request through the proxy checks reachability without
// changing the candidate pool's health or latency observations.
func (u *URLTest) rememberReconnectProxy(proxy C.Proxy) {
	u.selectionMu.Lock()
	defer u.selectionMu.Unlock()
	state := u.reconnect
	if state == nil || state.ctx.Err() != nil || state.probing || u.selected != "" || u.fastNode != proxy {
		return
	}
	id := state.identities[proxy.Name()]
	retryAfter := time.Minute
	if state.lastOK {
		retryAfter = 30 * time.Minute
	}
	if id == "" || id == state.lastID && time.Since(state.lastProbe) < retryAfter {
		return
	}

	state.probing = true
	state.lastID, state.lastProbe = id, time.Now()
	go func() {
		ctx, cancel := context.WithTimeout(state.ctx, reconnectProbeTimeout)
		defer cancel()
		ok := state.verify(ctx, proxy, u.testUrl)
		u.selectionMu.Lock()
		defer u.selectionMu.Unlock()
		state.probing = false
		state.lastOK = false
		if ok && u.reconnect == state && ctx.Err() == nil && u.fastNode == proxy && u.selected == "" {
			state.lastOK = true
			writeReconnectRecord(state.path, reconnectRecord{NodeID: id, ValidatedAt: time.Now()})
		}
	}()
}

func readReconnectRecord(path string, ttlHours int, now time.Time) (reconnectRecord, string) {
	var record reconnectRecord
	file, err := os.Open(path)
	if os.IsNotExist(err) {
		return record, "cache_miss"
	}
	if err != nil {
		return record, "cache_unavailable"
	}
	defer file.Close()

	body, err := io.ReadAll(io.LimitReader(file, 1025))
	if err != nil || len(body) > 1024 || json.Unmarshal(body, &record) != nil {
		return record, "cache_invalid"
	}
	id, err := hex.DecodeString(record.NodeID)
	if err != nil || len(id) != sha256.Size || record.ValidatedAt.IsZero() || record.ValidatedAt.After(now) {
		return record, "cache_invalid"
	}
	ttl := defaultReconnectTTL
	if ttlHours != 0 {
		ttl = time.Duration(ttlHours) * time.Hour
	}
	if now.Sub(record.ValidatedAt) >= ttl {
		return record, "cache_expired"
	}
	return record, ""
}

func writeReconnectRecord(path string, record reconnectRecord) {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return
	}
	file, err := os.CreateTemp(dir, ".pending-")
	if err != nil {
		return
	}
	defer os.Remove(file.Name())
	err = json.NewEncoder(file).Encode(record)
	closeErr := file.Close()
	if err == nil && closeErr == nil {
		_ = os.Rename(file.Name(), path)
	}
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
