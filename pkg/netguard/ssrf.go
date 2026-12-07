package netguard

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"
)

var (
	ErrBlockedScheme   = errors.New("only http and https webhook targets are allowed")
	ErrBlockedAddress  = errors.New("target resolves to a blocked private, loopback, or metadata IP address")
	ErrRedirectBlocked = errors.New("outbound webhook HTTP redirects are disabled for SSRF protection")
)

var cgnatPrefix = netip.MustParsePrefix("100.64.0.0/10")

// IsBlockedIP reports whether ip points to loopback, private RFC1918/ULA, link-local/cloud metadata,
// multicast, unspecified, or carrier-grade NAT space.
func IsBlockedIP(ip net.IP) bool {
	if ip == nil {
		return true
	}
	addr, ok := netip.AddrFromSlice(ip)
	if !ok {
		return true
	}
	addr = addr.Unmap()
	return addr.IsLoopback() ||
		addr.IsPrivate() ||
		addr.IsLinkLocalUnicast() ||
		addr.IsLinkLocalMulticast() ||
		addr.IsMulticast() ||
		addr.IsUnspecified() ||
		cgnatPrefix.Contains(addr)
}

// ValidateTargetURL checks scheme, host presence, and literal IP restrictions before persisting an endpoint.
func ValidateTargetURL(rawURL string, allowPrivate bool) error {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return fmt.Errorf("invalid url: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return ErrBlockedScheme
	}
	host := u.Hostname()
	if host == "" {
		return errors.New("url host is required")
	}
	if !allowPrivate {
		lower := strings.ToLower(host)
		if lower == "localhost" || strings.HasSuffix(lower, ".localhost") || strings.HasSuffix(lower, ".internal") {
			return ErrBlockedAddress
		}
		if ip := net.ParseIP(host); ip != nil && IsBlockedIP(ip) {
			return ErrBlockedAddress
		}
	}
	return nil
}

// SafeDialContext resolves DNS and verifies every target IP at dial time (prevents DNS rebinding SSRF).
func SafeDialContext(dialer *net.Dialer, allowPrivate bool) func(ctx context.Context, network, addr string) (net.Conn, error) {
	if dialer == nil {
		dialer = &net.Dialer{Timeout: 2 * time.Second, KeepAlive: 30 * time.Second}
	}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		if allowPrivate {
			return dialer.DialContext(ctx, network, addr)
		}
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, err
		}
		ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
		if err != nil {
			return nil, err
		}
		if len(ips) == 0 {
			return nil, ErrBlockedAddress
		}
		var allowed net.IP
		for _, ipAddr := range ips {
			if IsBlockedIP(ipAddr.IP) {
				return nil, fmt.Errorf("%w: %s -> %s", ErrBlockedAddress, host, ipAddr.IP.String())
			}
			if allowed == nil {
				allowed = ipAddr.IP
			}
		}
		return dialer.DialContext(ctx, network, net.JoinHostPort(allowed.String(), port))
	}
}

// NoRedirect prevents open-redirect SSRF attacks toward internal hosts.
func NoRedirect(_ *http.Request, _ []*http.Request) error {
	return ErrRedirectBlocked
}
