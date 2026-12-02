package outboundgroup

import (
	"context"
	"encoding/pem"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/component/ca"
	C "github.com/metacubex/mihomo/constant"
	"github.com/stretchr/testify/require"
)

func TestReconnectChecksOnlyTheSavedNodeAndKeepsItSticky(t *testing.T) {
	saved, fast := sample("saved", 110), sample("fast", 15)
	u, _ := group(t, 30, fast, saved)
	path := filepath.Join(t.TempDir(), "account-network-group.json")
	id := strings.Repeat("a", 64)
	writeReconnectRecord(path, reconnectRecord{NodeID: id, ValidatedAt: time.Now()})
	var calls []C.Proxy
	state := &reconnectState{
		ctx: context.Background(), path: path, identities: map[string]string{saved.Name(): id},
		verify: func(ctx context.Context, p C.Proxy, url string) bool {
			deadline, ok := ctx.Deadline()
			require.True(t, ok)
			require.LessOrEqual(t, time.Until(deadline), reconnectProbeTimeout)
			calls = append(calls, p)
			return true
		},
	}
	require.True(t, u.prepareReconnect(state, 0))
	require.Equal(t, []C.Proxy{saved}, calls)
	require.Empty(t, u.selected)
	require.Same(t, saved, u.fast(false))
	saved.alive.Store(false)
	require.Same(t, fast, u.fast(false))
	saved.alive.Store(true)
	require.Same(t, fast, u.fast(false))
}

func TestReconnectRejectsInvalidCacheAndRespectsManualSelection(t *testing.T) {
	id := strings.Repeat("a", 64)
	for _, tc := range []struct {
		name       string
		age        time.Duration
		id         string
		wantsProbe bool
		manual     bool
	}{
		{name: "cold"},
		{name: "corrupt", id: "bad"},
		{name: "expired", id: id, age: 25 * time.Hour},
		{name: "changed", id: strings.Repeat("b", 64)},
		{name: "unreachable", id: id, wantsProbe: true},
		{name: "manual", id: id, manual: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			saved, fast := sample("saved", 110), sample("fast", 15)
			u, _ := group(t, 30, fast, saved)
			path := filepath.Join(t.TempDir(), "another-scope.json")
			if tc.id != "" {
				writeReconnectRecord(path, reconnectRecord{NodeID: tc.id, ValidatedAt: time.Now().Add(-tc.age)})
			}
			if tc.manual {
				u.ForceSet(saved.Name())
			}
			probed := false
			require.False(t, u.prepareReconnect(&reconnectState{
				ctx: context.Background(), path: path, identities: map[string]string{saved.Name(): id},
				verify: func(context.Context, C.Proxy, string) bool { probed = true; return false },
			}, 0))
			require.Equal(t, tc.wantsProbe, probed)
			if tc.manual {
				require.Same(t, saved, u.fast(false))
			} else {
				require.Same(t, fast, u.fast(false))
			}
		})
	}
}

func TestReconnectConnectAttemptCancellationDoesNotPublish(t *testing.T) {
	fast := sample("fast", 15)
	u, _ := group(t, 30, fast)
	path := filepath.Join(t.TempDir(), "scope.json")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	id := strings.Repeat("a", 64)
	require.False(t, u.prepareReconnect(&reconnectState{
		ctx: ctx, path: path, identities: map[string]string{fast.Name(): id},
		verify: func(ctx context.Context, _ C.Proxy, _ string) bool {
			cancel()
			<-ctx.Done()
			close(done)
			return true
		},
	}, 0))
	u.rememberReconnectProxy(u.fast(false))
	<-done
	require.Eventually(t, func() bool {
		u.selectionMu.Lock()
		defer u.selectionMu.Unlock()
		return !u.reconnect.probing
	}, time.Second, time.Millisecond)
	_, err := os.Stat(path)
	require.ErrorIs(t, err, os.ErrNotExist)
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
