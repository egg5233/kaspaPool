package stratum

import (
	"bufio"
	"net"
	"strings"
	"testing"
	"time"
)

// fakeAddrConn satisfies just enough of net.Conn for readProxyHeader, whose
// error paths only call RemoteAddr.
type fakeAddrConn struct {
	net.Conn
}

func (fakeAddrConn) RemoteAddr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(192, 0, 2, 1), Port: 9}
}

func headerConn(input string) *Conn {
	return &Conn{
		Conn: fakeAddrConn{},
		buf:  bufio.NewReader(strings.NewReader(input)),
	}
}

func TestReadProxyHeaderParsesValidV1(t *testing.T) {
	l := &SplitListener{proxyProtocol: true}
	addr, err := l.readProxyHeader(headerConn("PROXY TCP4 203.0.113.7 10.0.0.1 41000 3032\r\npayload"))
	if err != nil {
		t.Fatal(err)
	}
	tcp, ok := addr.(*net.TCPAddr)
	if !ok {
		t.Fatalf("expected *net.TCPAddr, got %T", addr)
	}
	if tcp.IP.String() != "203.0.113.7" || tcp.Port != 41000 {
		t.Fatalf("parsed %v, want 203.0.113.7:41000", tcp)
	}
}

func TestReadProxyHeaderRejectsMalformedInput(t *testing.T) {
	cases := []struct {
		name  string
		input string
	}{
		{"wrong prefix", "PROXIED TCP4 1.2.3.4 5.6.7.8 1 2\r\n"},
		{"too few fields", "PROXY TCP4 1.2.3.4\r\n"},
		{"bad source ip", "PROXY TCP4 notanip 5.6.7.8 1 2\r\n"},
		{"bad source port", "PROXY TCP4 1.2.3.4 5.6.7.8 notaport 2\r\n"},
		{"port out of range", "PROXY TCP4 1.2.3.4 5.6.7.8 70000 2\r\n"},
		{"oversized line", "PROXY TCP4 1.2.3.4 5.6.7.8 1 2 " + strings.Repeat("x", 200) + "\r\n"},
		{"no newline at all", "PROXY TCP4 " + strings.Repeat("x", 8192)},
	}
	l := &SplitListener{proxyProtocol: true}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := l.readProxyHeader(headerConn(tc.input)); err == nil {
				t.Fatal("malformed PROXY header accepted")
			}
		})
	}
}

// tcpPair returns a connected client/server TCP pair.
func tcpPair(t *testing.T) (client net.Conn, server *net.TCPConn) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	done := make(chan struct{})
	go func() {
		defer close(done)
		c, err := l.Accept()
		if err != nil {
			return
		}
		server = c.(*net.TCPConn)
	}()
	client, err = net.Dial("tcp", l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	<-done
	if server == nil {
		t.Fatal("accept failed")
	}
	t.Cleanup(func() { client.Close(); server.Close() })
	return client, server
}

// A client that sends only "P" and then goes silent must not be able to
// hold the connection open: the PROXY header read has a deadline.
func TestConvertConnTimesOutOnPartialProxyHeader(t *testing.T) {
	saved := proxyHeaderTimeout
	proxyHeaderTimeout = 100 * time.Millisecond
	defer func() { proxyHeaderTimeout = saved }()

	client, server := tcpPair(t)
	if _, err := client.Write([]byte("P")); err != nil {
		t.Fatal(err)
	}

	l := &SplitListener{proxyProtocol: true}
	errCh := make(chan error, 1)
	go func() {
		_, _, err := l.ConvertConn(server)
		errCh <- err
	}()

	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("expected an error for a stalled PROXY header")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ConvertConn still blocked after the header deadline")
	}
}

func TestConvertConnParsesProxyThenPayload(t *testing.T) {
	client, server := tcpPair(t)
	if _, err := client.Write([]byte("PROXY TCP4 203.0.113.7 10.0.0.1 41000 3032\r\n{")); err != nil {
		t.Fatal(err)
	}

	l := &SplitListener{proxyProtocol: true}
	conn, clientAddr, err := l.ConvertConn(server)
	if err != nil {
		t.Fatal(err)
	}
	if clientAddr == nil || clientAddr.String() != "203.0.113.7:41000" {
		t.Fatalf("forwarded address = %v, want 203.0.113.7:41000", clientAddr)
	}
	buf := make([]byte, 1)
	if _, err := conn.Read(buf); err != nil || buf[0] != '{' {
		t.Fatalf("payload after header not preserved: %q, %v", buf, err)
	}
}

// Without proxyProtocol enabled a "P" first byte is ordinary payload and
// must not be consumed as a header.
func TestConvertConnIgnoresProxyWhenDisabled(t *testing.T) {
	client, server := tcpPair(t)
	if _, err := client.Write([]byte("PING\n")); err != nil {
		t.Fatal(err)
	}

	l := &SplitListener{proxyProtocol: false}
	conn, clientAddr, err := l.ConvertConn(server)
	if err != nil {
		t.Fatal(err)
	}
	if clientAddr != nil {
		t.Fatalf("unexpected forwarded address %v", clientAddr)
	}
	buf := make([]byte, 5)
	if _, err := conn.Read(buf); err != nil || string(buf) != "PING\n" {
		t.Fatalf("payload consumed: %q, %v", buf, err)
	}
}
