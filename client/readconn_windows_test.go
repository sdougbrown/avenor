package client

import (
	"errors"
	"io"
	"net"
	"os"
	"testing"
	"time"
)

type scriptedReadConn struct {
	net.Conn
	read     func([]byte) (int, error)
	deadline time.Time
}

func (c *scriptedReadConn) Read(p []byte) (int, error)        { return c.read(p) }
func (c *scriptedReadConn) SetReadDeadline(t time.Time) error { c.deadline = t; return nil }
func (c *scriptedReadConn) SetWriteDeadline(time.Time) error  { return nil }

func TestReadConn(t *testing.T) {
	other := errors.New("read failed")
	for _, tc := range []struct {
		name         string
		firstTimeout bool
		data         string
		err, want    error
	}{
		{"timeout then data", true, "frame\n", nil, nil},
		{"data with timeout", false, "frame\n", os.ErrDeadlineExceeded, nil},
		{"EOF", false, "", io.EOF, io.EOF},
		{"other error", false, "", other, other},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := &scriptedReadConn{}
			raw.read = func(p []byte) (int, error) {
				if tc.firstTimeout {
					tc.firstTimeout = false
					return 0, os.ErrDeadlineExceeded
				}
				return copy(p, tc.data), tc.err
			}
			c := &readConn{Conn: raw}
			var p [32]byte
			n, err := c.Read(p[:])
			if string(p[:n]) != tc.data || err != tc.want {
				t.Fatalf("Read = %q, %v; want %q, %v", p[:n], err, tc.data, tc.want)
			}
		})
	}
}

func TestReadConnCallerDeadline(t *testing.T) {
	for _, both := range []bool{false, true} {
		raw := &scriptedReadConn{}
		c := &readConn{Conn: raw}
		want := time.Now().Add(-time.Second)
		set := c.SetReadDeadline
		if both {
			set = c.SetDeadline
		}
		if err := set(want); err != nil {
			t.Fatal(err)
		}
		raw.read = func([]byte) (int, error) {
			if raw.deadline != want {
				t.Fatalf("read deadline = %v, want %v", raw.deadline, want)
			}
			return 0, os.ErrDeadlineExceeded
		}
		if _, err := c.Read(make([]byte, 1)); err != os.ErrDeadlineExceeded {
			t.Fatalf("Read error = %v", err)
		}
	}
}
