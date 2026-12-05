// Package resp is a deliberately small Redis client built on the standard
// library. It implements just enough of the RESP protocol (arrays of bulk
// strings out; simple strings, errors, integers, bulk strings and arrays in)
// to run Lua scripts, and keeps a pool of reusable TCP connections.
package resp

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"time"
)

// Error is an error reply returned by the Redis server (e.g. "NOSCRIPT ...").
type Error string

func (e Error) Error() string { return string(e) }

// Client is a pooled Redis client. It is safe for concurrent use.
type Client struct {
	addr    string
	timeout time.Duration
	pool    chan *conn
}

type conn struct {
	nc net.Conn
	r  *bufio.Reader
	w  *bufio.Writer
}

// New creates a client with up to poolSize idle connections kept for reuse.
// Connections are dialed lazily.
func New(addr string, poolSize int, timeout time.Duration) *Client {
	if poolSize <= 0 {
		poolSize = 16
	}
	if timeout <= 0 {
		timeout = 200 * time.Millisecond
	}
	return &Client{addr: addr, timeout: timeout, pool: make(chan *conn, poolSize)}
}

func (c *Client) get(ctx context.Context) (*conn, error) {
	select {
	case cn := <-c.pool:
		return cn, nil
	default:
	}
	d := net.Dialer{Timeout: c.timeout}
	nc, err := d.DialContext(ctx, "tcp", c.addr)
	if err != nil {
		return nil, err
	}
	if tc, ok := nc.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	return &conn{nc: nc, r: bufio.NewReaderSize(nc, 4096), w: bufio.NewWriterSize(nc, 4096)}, nil
}

func (c *Client) put(cn *conn) {
	select {
	case c.pool <- cn:
	default:
		_ = cn.nc.Close()
	}
}

// Do sends one command and returns its reply as one of: string, int64,
// []any, or nil. A server error reply is returned as an Error.
func (c *Client) Do(ctx context.Context, args ...string) (any, error) {
	cn, err := c.get(ctx)
	if err != nil {
		return nil, err
	}
	deadline := time.Now().Add(c.timeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	_ = cn.nc.SetDeadline(deadline)

	if err := writeCommand(cn.w, args); err != nil {
		_ = cn.nc.Close()
		return nil, err
	}
	reply, err := readReply(cn.r)
	var rerr Error
	if err != nil && !errors.As(err, &rerr) {
		// Network/protocol problem: the connection state is unknown, drop it.
		_ = cn.nc.Close()
		return nil, err
	}
	c.put(cn) // a server error reply leaves the connection healthy
	return reply, err
}

// Close closes all idle pooled connections.
func (c *Client) Close() error {
	for {
		select {
		case cn := <-c.pool:
			_ = cn.nc.Close()
		default:
			return nil
		}
	}
}

func writeCommand(w *bufio.Writer, args []string) error {
	fmt.Fprintf(w, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(w, "$%d\r\n%s\r\n", len(a), a)
	}
	return w.Flush()
}

func readLine(r *bufio.Reader) (string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}
	if len(line) < 2 || line[len(line)-2] != '\r' {
		return "", errors.New("resp: malformed line")
	}
	return line[:len(line)-2], nil
}

func readReply(r *bufio.Reader) (any, error) {
	line, err := readLine(r)
	if err != nil {
		return nil, err
	}
	if line == "" {
		return nil, errors.New("resp: empty reply")
	}
	body := line[1:]
	switch line[0] {
	case '+':
		return body, nil
	case '-':
		return nil, Error(body)
	case ':':
		return strconv.ParseInt(body, 10, 64)
	case '$':
		n, err := strconv.Atoi(body)
		if err != nil {
			return nil, err
		}
		if n < 0 {
			return nil, nil
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		return string(buf[:n]), nil
	case '*':
		n, err := strconv.Atoi(body)
		if err != nil {
			return nil, err
		}
		if n < 0 {
			return nil, nil
		}
		out := make([]any, n)
		for i := range out {
			v, err := readReply(r)
			if err != nil {
				var rerr Error
				if errors.As(err, &rerr) {
					out[i] = rerr // nested error element; keep reading
					continue
				}
				return nil, err
			}
			out[i] = v
		}
		return out, nil
	default:
		return nil, fmt.Errorf("resp: unknown reply type %q", line[0])
	}
}
