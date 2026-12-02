package outboundgroup

import (
	"context"
	"encoding/pem"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/component/ca"
	C "github.com/metacubex/mihomo/constant"
	"github.com/stretchr/testify/require"
)

func TestReconnectRandomPoolVerifiesOneAndKeepsItSticky(t *testing.T) {
	a, b, outside := sample("a", 40), sample("b", 60), sample("outside", 160)
	path := filepath.Join(t.TempDir(), "history.json")
	now := time.Now()
	identities := map[string]string{"a": "a", "b": "b", "outside": "c"}
	require.True(t, writeReconnectHistory(path, reconnectHistory{
		"a": {Delay: 40, Time: now}, "b": {Delay: 60, Time: now}, "c": {Delay: 160, Time: now},
	}))
	selected := map[C.Proxy]bool{}
	for i := 0; i < 64; i++ {
		u, _ := group(t, 100, a, b, outside)
		calls := []C.Proxy{}
		require.True(t, u.prepareReconnect(&reconnectState{
			ctx: context.Background(), path: path, identities: identities, ttl: defaultReconnectTTL,
			verify: func(ctx context.Context, p C.Proxy, _ string) bool {
				deadline, ok := ctx.Deadline()
				require.True(t, ok)
				require.LessOrEqual(t, time.Until(deadline), reconnectProbeTimeout)
				calls = append(calls, p)
				return true
			},
		}))
		require.Len(t, calls, 1)
		require.Empty(t, u.selected)
		current := calls[0].(*poolProxy)
		selected[current] = true
		require.Same(t, current, u.fast(false))
		originalDelay := current.delay.Swap(200)
		require.Same(t, current, u.fast(false))
		current.delay.Store(originalDelay)
		current.alive.Store(false)
		successor := u.fast(false)
		require.NotSame(t, current, successor)
		current.alive.Store(true)
		require.Same(t, successor, u.fast(false))
	}
	require.Equal(t, map[C.Proxy]bool{a: true, b: true}, selected)
	unchanged, reason := readReconnectHistory(path)
	require.Empty(t, reason)
	require.Equal(t, now.UnixNano(), unchanged["a"].Time.UnixNano())
}

func TestReconnectFallsBackSafely(t *testing.T) {
	for _, tc := range []struct {
		name       string
		cache      string
		wantsProbe bool
	}{
		{name: "cold"},
		{name: "corrupt", cache: "{{"},
		{name: "legacy", cache: `{"node_id":"a","validated_at":"2026-11-01T00:00:00Z"}`},
		{name: "expired", cache: historyJSON("a", 50, time.Now().Add(-25*time.Hour))},
		{name: "future", cache: historyJSON("a", 50, time.Now().Add(time.Hour))},
		{name: "changed", cache: historyJSON("removed", 50, time.Now())},
		{name: "unreachable", cache: historyJSON("a", 50, time.Now()), wantsProbe: true},
		{name: "manual", cache: historyJSON("a", 50, time.Now())},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b := sample("a", 50), sample("b", 20)
			u, _ := group(t, 0, a, b)
			path := filepath.Join(t.TempDir(), "history.json")
			if tc.cache != "" {
				require.NoError(t, os.WriteFile(path, []byte(tc.cache), 0600))
			}
			if tc.name == "manual" {
				u.ForceSet(a.Name())
			}
			probed := false
			require.False(t, u.prepareReconnect(&reconnectState{
				ctx: context.Background(), path: path, identities: map[string]string{"a": "a"}, ttl: defaultReconnectTTL,
				verify: func(context.Context, C.Proxy, string) bool { probed = true; return false },
			}))
			require.Equal(t, tc.wantsProbe, probed)
			if tc.name == "manual" {
				require.Same(t, a, u.fast(false))
			} else {
				require.Same(t, b, u.fast(false))
			}
			if tc.wantsProbe {
				_, reason := readReconnectHistory(path)
				require.Equal(t, "cache_miss", reason)
			}
		})
	}
}

func historyJSON(id string, delay uint16, timestamp time.Time) string {
	return fmt.Sprintf(`{%q:{"delay":%d,"time":%q}}`, id, delay, timestamp.Format(time.RFC3339Nano))
}

type verifyProxy struct {
	C.Proxy
	address string
	calls   int
}

func (p *verifyProxy) DialContext(ctx context.Context, metadata *C.Metadata) (C.Conn, error) {
	p.calls++
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", p.address)
	if err != nil {
		return nil, err
	}
	return &testConn{ExtendedConn: N.NewExtendedConn(conn)}, nil
}

type testConn struct {
	C.Connection
	N.ExtendedConn
}

func TestReconnectValidationRequiresProxiedHTTPS204(t *testing.T) {
	for _, tc := range []struct {
		status int
		want   bool
	}{
		{204, true}, {200, false}, {302, false},
	} {
		t.Run(http.StatusText(tc.status), func(t *testing.T) {
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				require.Equal(t, "GET", r.Method)
				w.Header().Set("Location", "https://not-the-validation-server.invalid/")
				w.WriteHeader(tc.status)
			}))
			defer server.Close()
			certificate := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
			require.NoError(t, ca.AddCertificate(string(certificate)))
			t.Cleanup(ca.ResetCertificate)
			proxy := &verifyProxy{address: server.Listener.Addr().String()}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			require.Equal(t, tc.want, verifyProxyReachability(ctx, proxy, server.URL))
			require.Equal(t, 1, proxy.calls)
		})
	}
}
