//go:build !windows

package client

import "net"

func wrapReadConn(conn net.Conn) net.Conn { return conn }

func controlUnixConn(conn net.Conn) (*net.UnixConn, bool) {
	unix, ok := conn.(*net.UnixConn)
	return unix, ok
}
