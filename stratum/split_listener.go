package stratum

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"
)

// SplitListener serves plain TCP and TLS miners on the same port by
// sniffing the first byte of each connection. When enabled per port, it
// also understands HAProxy's PROXY protocol v1 so the pool sees the real
// client address when running behind a load balancer.
type SplitListener struct {
	config *tls.Config
	// proxyProtocol must only be enabled for ports that are reachable
	// exclusively through a trusted load balancer; otherwise any client
	// could claim an arbitrary source address.
	proxyProtocol bool
}

const (
	// A TLS connection always starts with a handshake record (0x16); the
	// PROXY protocol v1 header starts with ASCII "PROXY " ('P' = 0x50).
	tlsHandshakeByte  = 0x16
	proxyProtocolByte = 'P'

	// proxyHeaderMaxLen bounds the PROXY v1 header line (spec: 107 bytes).
	proxyHeaderMaxLen = 128
)

// proxyHeaderTimeout bounds how long a client may take to deliver the full
// PROXY header once its first byte arrived. Without it, one byte of "P"
// would hold a connection and its goroutine open forever. A var so tests
// can shorten it.
var proxyHeaderTimeout = 5 * time.Second

// ConvertConn wraps the raw TCP connection into a plain or TLS connection
// depending on the sniffed first byte. When a PROXY protocol header is
// present (and enabled), the parsed original client address is returned as
// well.
func (l *SplitListener) ConvertConn(c *net.TCPConn) (net.Conn, net.Addr, error) {
	c.SetKeepAlive(false)
	bconn := &Conn{
		Conn: c,
		buf:  bufio.NewReader(c),
	}

	hdr, err := bconn.Peek(1)
	if err != nil {
		return nil, nil, err
	}

	if l.proxyProtocol && bytes.Equal(hdr, []byte{proxyProtocolByte}) {
		// The header must arrive promptly and completely; the deadline is
		// lifted again once parsed (the stratum client applies its own).
		c.SetReadDeadline(time.Now().Add(proxyHeaderTimeout))
		clientAddr, err := l.readProxyHeader(bconn)
		if err != nil {
			return nil, nil, err
		}
		c.SetReadDeadline(time.Time{})

		// The payload behind the PROXY header may itself be TLS.
		hdr2, err := bconn.Peek(1)
		if err != nil {
			return nil, nil, err
		}
		if bytes.Equal(hdr2, []byte{tlsHandshakeByte}) {
			return l.tlsConn(bconn, clientAddr)
		}
		return bconn, clientAddr, nil
	}

	if bytes.Equal(hdr, []byte{tlsHandshakeByte}) {
		return l.tlsConn(bconn, nil)
	}
	return bconn, nil, nil
}

// tlsConn upgrades to TLS, or rejects the connection when this port has no
// TLS configuration (a nil config would make every handshake fail anyway).
func (l *SplitListener) tlsConn(bconn *Conn, clientAddr net.Addr) (net.Conn, net.Addr, error) {
	if l.config == nil {
		return nil, nil, fmt.Errorf("TLS handshake on non-TLS port from %s", bconn.RemoteAddr())
	}
	return tls.Server(bconn, l.config), clientAddr, nil
}

// readProxyHeader consumes and parses a PROXY protocol v1 line:
// "PROXY TCP4 <srcIP> <dstIP> <srcPort> <dstPort>\r\n"
func (l *SplitListener) readProxyHeader(bconn *Conn) (net.Addr, error) {
	// ReadSlice caps the read at the bufio buffer size, so a client cannot
	// grow memory by streaming a newline-free header.
	raw, err := bconn.buf.ReadSlice('\n')
	if err != nil {
		if err == bufio.ErrBufferFull {
			return nil, fmt.Errorf("oversized PROXY header from %s", bconn.RemoteAddr())
		}
		return nil, err
	}
	line := string(raw)
	if len(line) > proxyHeaderMaxLen {
		return nil, fmt.Errorf("oversized PROXY header (%d bytes)", len(line))
	}
	if !strings.HasPrefix(line, "PROXY ") {
		return nil, fmt.Errorf("malformed PROXY header: %q", line)
	}

	headerParts := strings.Split(strings.TrimSpace(line), " ")
	if len(headerParts) < 6 {
		return nil, fmt.Errorf("malformed PROXY header: %q", line)
	}
	clientIP := net.ParseIP(headerParts[2])
	if clientIP == nil {
		return nil, fmt.Errorf("invalid PROXY source address: %q", headerParts[2])
	}
	clientPort, err := strconv.Atoi(headerParts[4])
	if err != nil || clientPort < 0 || clientPort > 65535 {
		return nil, fmt.Errorf("invalid PROXY source port: %q", headerParts[4])
	}
	return &net.TCPAddr{IP: clientIP, Port: clientPort}, nil
}

type peekResult struct {
	Result []byte
	Error  error
}

// Conn is a net.Conn with a buffered reader so the first bytes can be
// peeked without consuming them.
type Conn struct {
	net.Conn
	buf *bufio.Reader
}

func (c *Conn) Close() error {
	tcpConn := c.Conn.(*net.TCPConn)
	if err := tcpConn.SetLinger(0); err != nil {
		return err
	}
	return tcpConn.Close()
}

func (c Conn) Read(b []byte) (int, error) {
	return c.buf.Read(b)
}

// Peek reads ahead without consuming, bounded by a timeout so a silent
// connection cannot stall the accept path.
func (c Conn) Peek(n int) ([]byte, error) {
	result := make(chan peekResult, 1)
	go func() {
		r, err := c.buf.Peek(n)
		result <- peekResult{Result: r, Error: err}
	}()
	select {
	case <-time.After(500 * time.Millisecond):
		return nil, fmt.Errorf("peek time out:%s", c.RemoteAddr())
	case result := <-result:
		return result.Result, result.Error
	}
}
