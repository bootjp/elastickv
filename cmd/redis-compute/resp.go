package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"io"
	"net"
	"strconv"
	"time"

	"github.com/bootjp/elastickv/adapter"
	"github.com/bootjp/elastickv/internal"
	"github.com/cockroachdb/errors"
)

const (
	idleTimeout  = time.Minute
	writeTimeout = 2 * adapter.ComputeTimeout
	maxArguments = 16
	maxPayload   = adapter.ComputeMaxKeyBytes + adapter.ComputeMaxCommandBytes
)

func serveClient(ctx context.Context, raw net.Conn, cfg *tls.Config, client adapter.RedisComputeClient) {
	handshake, cancel := context.WithTimeout(ctx, adapter.ComputeTimeout)
	conn, err := internal.AcceptComputeTLS(handshake, raw, cfg)
	cancel()
	if err != nil {
		return
	}
	defer conn.Close()
	input := bufio.NewReader(conn)
	limit := maxPayload
	if client.Write != nil {
		limit += adapter.ComputeMaxValueBytes
	}
	for ctx.Err() == nil {
		if conn.SetReadDeadline(time.Now().Add(idleTimeout)) != nil {
			return
		}
		args, err := readCommand(input, limit)
		if conn.SetWriteDeadline(time.Now().Add(writeTimeout)) != nil {
			return
		}
		if err != nil {
			if errors.Is(err, errInvalidFrame) {
				_, _ = io.WriteString(conn, "-ERR invalid or oversized RESP2 command\r\n")
			}
			return
		}
		// Serialize per connection so pipelined commands retain their order.
		reply, closeSession := client.Command(ctx, args)
		if _, err := conn.Write(reply); err != nil || closeSession {
			return
		}
	}
}

var errInvalidFrame = errors.New("invalid RESP2 frame")

// Only arrays of bulk strings are accepted. Limit the entire command and
// check each length before allocating or waiting for the payload.
func readCommand(r *bufio.Reader, remaining int) ([][]byte, error) {
	count, err := readLength(r, '*', maxArguments)
	if err != nil {
		return nil, err
	}
	args := make([][]byte, 0, count)
	for range count {
		n, err := readLength(r, '$', remaining)
		if err != nil {
			return nil, err
		}
		buf := make([]byte, n+len("\r\n"))
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, errors.WithStack(err)
		}
		if string(buf[n:]) != "\r\n" {
			return nil, errInvalidFrame
		}
		args = append(args, buf[:n:n])
		remaining -= n
	}
	return args, nil
}

func readLength(r *bufio.Reader, prefix byte, limit int) (int, error) {
	line, err := r.ReadSlice('\n')
	if errors.Is(err, bufio.ErrBufferFull) {
		return 0, errInvalidFrame
	}
	if err != nil {
		return 0, errors.WithStack(err)
	}
	const minLength = len("$0\r\n")
	if len(line) < minLength || line[0] != prefix || line[len(line)-2] != '\r' {
		return 0, errInvalidFrame
	}
	const lengthBits = 32
	n, err := strconv.ParseUint(string(line[1:len(line)-2]), 10, lengthBits)
	if err != nil || limit < 0 || n > uint64(limit) {
		return 0, errInvalidFrame
	}
	return int(n), nil
}
