package client

import (
	"errors"
	"net"
	"os"
	"sync"
	"time"
)

func wrapReadConn(conn net.Conn) net.Conn { return &readConn{Conn: conn} }

func controlUnixConn(conn net.Conn) (*net.UnixConn, bool) {
	if c, ok := conn.(*readConn); ok {
		conn = c.Conn
	}
	unix, ok := conn.(*net.UnixConn)
	return unix, ok
}

// A pending Windows AF_UNIX read can miss a peer close. Periodically cancel
// the pending read so a fresh read can observe EOF.
type readConn struct {
	net.Conn
	readMu         sync.Mutex
	mu             sync.Mutex
	callerDeadline time.Time
	pollDeadline   time.Time
}

func (c *readConn) Read(p []byte) (int, error) {
	c.readMu.Lock()
	defer c.readMu.Unlock()
	for {
		c.mu.Lock()
		c.pollDeadline = time.Now().Add(time.Second)
		err := c.Conn.SetReadDeadline(c.effectiveDeadline())
		if err != nil {
			c.pollDeadline = time.Time{}
		}
		c.mu.Unlock()
		if err != nil {
			return 0, err
		}

		n, err := c.Conn.Read(p)
		c.mu.Lock()
		c.pollDeadline = time.Time{}
		expired := !c.callerDeadline.IsZero() && !time.Now().Before(c.callerDeadline)
		c.mu.Unlock()
		if !errors.Is(err, os.ErrDeadlineExceeded) || expired {
			return n, err
		}
		if n > 0 {
			return n, nil
		}
	}
}

// effectiveDeadline requires mu and never lets polling extend a caller's deadline.
func (c *readConn) effectiveDeadline() time.Time {
	if c.pollDeadline.IsZero() || (!c.callerDeadline.IsZero() && c.callerDeadline.Before(c.pollDeadline)) {
		return c.callerDeadline
	}
	return c.pollDeadline
}

func (c *readConn) SetReadDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.callerDeadline = t
	return c.Conn.SetReadDeadline(c.effectiveDeadline())
}

func (c *readConn) SetDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.callerDeadline = t
	// Only the read side is constrained by polling.
	if err := c.Conn.SetReadDeadline(c.effectiveDeadline()); err != nil {
		return err
	}
	return c.Conn.SetWriteDeadline(t)
}
