package pgwire

import (
	"io"
	"net"
	"testing"
	"time"
)

// Asking for encryption again and again used to call the handshake recursively,
// until the stack overflow ended the whole server.
func TestRepeatedEncryptionRequestsAreRefused(t *testing.T) {
	s, _ := startLimitServer(t, nil)
	for name, code := range map[string]int32{"SSL": SSLRequestCode, "GSS": GSSENCRequestCode} {
		conn, err := net.Dial("tcp", s.listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = conn.Close() }()
		_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
		request := []byte{0, 0, 0, 8, byte(code >> 24), byte(code >> 16), byte(code >> 8), byte(code)}
		answers := 0
		for ; answers < 100; answers++ {
			if _, err := conn.Write(request); err != nil {
				break
			}
			if _, err := io.ReadFull(conn, make([]byte, 1)); err != nil {
				break
			}
		}
		if answers == 0 || answers > 2 {
			t.Errorf("%s: %d requests were answered on one connection", name, answers)
		}
	}
}
