package nethernet

import (
	"context"
	"net"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pion/webrtc/v4"
)

// recordingSignaling records the data of every signal it sends.
type recordingSignaling struct {
	*memorySignaling
	mu   sync.Mutex
	sent []string
}

func (s *recordingSignaling) Signal(ctx context.Context, signal *Signal) error {
	s.mu.Lock()
	s.sent = append(s.sent, signal.Data)
	s.mu.Unlock()
	return s.memorySignaling.Signal(ctx, signal)
}

func (s *recordingSignaling) all() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return strings.Join(s.sent, "\n")
}

func TestVanillaICECredentials(t *testing.T) {
	for _, trickle := range []bool{false, true} {
		mc, ms := newMemorySignalingPair("1", "2")
		client, server := &recordingSignaling{memorySignaling: mc}, &recordingSignaling{memorySignaling: ms}
		func() {
			defer mc.close()
			defer ms.close()
			l, err := (ListenConfig{DisableTrickleICE: !trickle, AllowAnonymous: true, SettingEngine: &webrtc.SettingEngine{}}).Listen(server)
			if err != nil {
				t.Fatalf("Listen() error = %v", err)
			}
			defer l.Close()
			accepted := make(chan net.Conn, 1)
			go func() {
				if c, err := l.Accept(); err == nil {
					accepted <- c
				}
			}()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			conn, err := Dialer{DisableTrickleICE: !trickle, SettingEngine: &webrtc.SettingEngine{}}.DialContext(ctx, server.NetworkID(), client)
			if err != nil {
				t.Fatalf("DialContext() error = %v", err)
			}
			defer conn.Close()
			var sc net.Conn
			select {
			case sc = <-accepted:
			case <-ctx.Done():
				t.Fatal("Accept() timed out")
			}
			defer sc.Close()
			go func() { _, _ = conn.Write([]byte("hello")) }()
			b := make([]byte, 8)
			if n, err := sc.Read(b); err != nil || string(b[:n]) != "hello" {
				t.Fatalf("Read() = %q, %v", b[:n], err)
			}

			for name, s := range map[string]*recordingSignaling{"offer": client, "answer": server} {
				data := s.all()
				ufrag := regexp.MustCompile(`a=ice-ufrag:(\S+)`).FindStringSubmatch(data)
				pwd := regexp.MustCompile(`a=ice-pwd:(\S+)`).FindStringSubmatch(data)
				if ufrag == nil || pwd == nil {
					t.Fatalf("%s (trickle %v): no ice-ufrag / ice-pwd in %q", name, trickle, data)
				}
				b64 := regexp.MustCompile(`^[A-Za-z0-9+/]+$`)
				if len(ufrag[1]) != 4 || !b64.MatchString(ufrag[1]) || len(pwd[1]) != 24 || !b64.MatchString(pwd[1]) {
					t.Fatalf("%s (trickle %v): ufrag %q pwd %q, want 4 / 24 base64 characters", name, trickle, ufrag[1], pwd[1])
				}
				if strings.Contains(data, "network-cost") || strings.Contains(data, "network-id 0") {
					t.Fatalf("%s (trickle %v): zero network-id / network-cost written: %q", name, trickle, data)
				}
			}
		}()
	}
}
