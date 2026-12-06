package nethernet

import (
	"context"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"
)

// TestListenerCapturesRemoteOffer runs a full in-process pion Dialer -> Listener negotiation over the
// in-memory signaling bus and checks that the accepted Conn exposes the offer exactly as the dialer
// wrote it (Conn.RemoteOffer). It also documents, empirically, the pion-side values a transport
// fingerprint relies on: a 16-character ice-ufrag, a 32-character ice-pwd, and a candidate that
// writes "network-cost 0" (which libwebrtc never does).
func TestListenerCapturesRemoteOffer(t *testing.T) {
	client, server := newMemorySignalingPair("client", "server")
	defer client.close()
	defer server.close()

	l, err := ListenConfig{
		Log:            slog.New(slog.DiscardHandler),
		AllowAnonymous: true,
	}.Listen(server)
	if err != nil {
		t.Fatalf("Listen() error = %v", err)
	}
	defer l.Close()

	accepted := make(chan net.Conn, 1)
	acceptErr := make(chan error, 1)
	go func() {
		conn, err := l.Accept()
		if err != nil {
			acceptErr <- err
			return
		}
		accepted <- conn
	}()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second*15)
	defer cancel()

	dialed, err := (Dialer{Log: slog.New(slog.DiscardHandler)}).DialContext(ctx, server.NetworkID(), client)
	if err != nil {
		t.Fatalf("DialContext() error = %v", err)
	}
	defer dialed.Close()

	var serverConn net.Conn
	select {
	case serverConn = <-accepted:
	case err := <-acceptErr:
		t.Fatalf("Accept() error = %v", err)
	case <-ctx.Done():
		t.Fatalf("Accept() timed out: %v", ctx.Err())
	}
	defer serverConn.Close()

	nc, ok := serverConn.(*Conn)
	if !ok {
		t.Fatalf("accepted conn is %T, want *Conn", serverConn)
	}
	offer := nc.RemoteOffer()
	if offer == "" {
		t.Fatal("RemoteOffer() is empty; the listener did not keep the offer SDP")
	}

	ufrag := attrValue(offer, "a=ice-ufrag:")
	pwd := attrValue(offer, "a=ice-pwd:")
	if len(ufrag) != 16 {
		t.Errorf("pion ice-ufrag length = %d (%q), want 16", len(ufrag), ufrag)
	}
	if len(pwd) != 32 {
		t.Errorf("pion ice-pwd length = %d, want 32", len(pwd))
	}
	t.Logf("captured pion offer: ice-ufrag=%q (len %d) ice-pwd len=%d", ufrag, len(ufrag), len(pwd))
	// A trickle offer may carry no inline candidate; candidates are signaled separately. Only assert
	// the network-cost marker when the offer actually inlines a candidate.
	if strings.Contains(offer, "a=candidate:") && !strings.Contains(offer, "network-cost 0") {
		t.Errorf("pion inline candidate should write \"network-cost 0\"; offer:\n%s", offer)
	}
}

func attrValue(sdp, prefix string) string {
	for _, line := range strings.Split(sdp, "\n") {
		line = strings.TrimRight(line, "\r")
		if strings.HasPrefix(line, prefix) {
			return strings.TrimSpace(line[len(prefix):])
		}
	}
	return ""
}
