package core

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"
)

// Egress deny-by-default. Every outbound HTTP client in this module resolves to
// http.DefaultTransport (http.DefaultClient, or &http.Client{Timeout} with nil Transport),
// so one DialContext guard covers LLM calls, fetch_url, web search, and the tool bridge.
// Loopback is always allowed; anything else needs its hostname on the allowlist.
// ponytail: process-global guard; per-run allowlists if runs ever need different policies.

var (
	egressMu    sync.Mutex
	egressAllow = map[string]bool{}
	egressOnce  sync.Once
)

// InstallEgressGuard installs the DialContext check (once) and allows the given hostnames.
func InstallEgressGuard(hosts ...string) {
	AllowEgress(hosts...)
	egressOnce.Do(func() {
		t, ok := http.DefaultTransport.(*http.Transport)
		if !ok {
			panic("egress guard: http.DefaultTransport is not *http.Transport")
		}
		base := t.DialContext
		if base == nil {
			base = (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext
		}
		t.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			host, _, err := net.SplitHostPort(addr)
			if err != nil {
				host = addr
			}
			if egressAllowed(host) {
				return base(ctx, network, addr)
			}
			return nil, fmt.Errorf("egress denied: host %q is not on the allowlist (allowed: %s). "+
				"Set AGENTD_EGRESS_ALLOW=host1,host2 before starting agentd, or call core.AllowEgress. "+
				"Loopback needs no entry", host, allowedHosts())
		}
	})
}

// AllowEgress adds hostnames to the allowlist. Accepts bare hosts or full URLs.
func AllowEgress(hosts ...string) {
	egressMu.Lock()
	defer egressMu.Unlock()
	for _, h := range hosts {
		if h = strings.TrimSpace(h); h == "" {
			continue
		}
		if strings.Contains(h, "://") {
			if u, err := url.Parse(h); err == nil && u.Hostname() != "" {
				h = u.Hostname()
			}
		}
		egressAllow[strings.ToLower(h)] = true
	}
}

func egressAllowed(host string) bool {
	h := strings.ToLower(host)
	if h == "localhost" {
		return true
	}
	if ip := net.ParseIP(h); ip != nil && ip.IsLoopback() {
		return true
	}
	egressMu.Lock()
	defer egressMu.Unlock()
	return egressAllow[h]
}

// allowedHosts renders the allowlist for the denial message. Empty is the
// common case and the one worth spelling out: an operator who set no
// AGENTD_EGRESS_ALLOW sees "none" and knows the guard is on and unconfigured,
// not that their hostname was rejected for some subtler reason.
func allowedHosts() string {
	egressMu.Lock()
	defer egressMu.Unlock()
	if len(egressAllow) == 0 {
		return "none"
	}
	hosts := make([]string, 0, len(egressAllow))
	for h := range egressAllow {
		hosts = append(hosts, h)
	}
	sort.Strings(hosts)
	return strings.Join(hosts, ", ")
}
