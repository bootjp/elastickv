package perfcheck

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	tableName = "latency"
	readValue = "read-fixture"
	setName   = "latency:set"
	setSize   = 64
)

type redisClient struct {
	conn    net.Conn
	reader  *bufio.Reader
	timeout time.Duration
}

func openRedis(ctx context.Context, port int, timeout time.Duration) (*redisClient, error) {
	dialer := net.Dialer{Timeout: timeout}
	conn, err := dialer.DialContext(ctx, "tcp4", address(port))
	if err != nil {
		return nil, fmt.Errorf("connect Redis: %w", err)
	}
	return &redisClient{conn: conn, reader: bufio.NewReader(conn), timeout: timeout}, nil
}

func (r *redisClient) command(args ...string) (string, error) {
	if err := r.conn.SetDeadline(time.Now().Add(r.timeout)); err != nil {
		return "", fmt.Errorf("set Redis deadline: %w", err)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(args))
	for _, arg := range args {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(arg), arg)
	}
	if _, err := io.WriteString(r.conn, b.String()); err != nil {
		return "", fmt.Errorf("send Redis command: %w", err)
	}
	return r.line()
}

func (r *redisClient) line() (string, error) {
	line, err := r.reader.ReadSlice('\n')
	if err != nil {
		return "", fmt.Errorf("read Redis response: %w", err)
	}
	if !bytes.HasSuffix(line, []byte("\r\n")) {
		return "", errors.New("incomplete Redis response")
	}
	return string(line[:len(line)-len("\r\n")]), nil
}

func (r *redisClient) bulk(header string, maxSize int) (string, error) {
	if !strings.HasPrefix(header, "$") {
		return "", fmt.Errorf("invalid Redis bulk header %q", header)
	}
	n, err := strconv.Atoi(header[1:])
	if err != nil || n < 0 || n > maxSize {
		return "", fmt.Errorf("invalid Redis bulk length %q", header)
	}
	value := make([]byte, n+len("\r\n"))
	if _, err := io.ReadFull(r.reader, value); err != nil {
		return "", fmt.Errorf("read Redis bulk response: %w", err)
	}
	if !bytes.Equal(value[n:], []byte("\r\n")) {
		return "", errors.New("incomplete Redis bulk response")
	}
	return string(value[:n]), nil
}

func (r *redisClient) set(key, value string) error {
	response, err := r.command(setOp, key, value)
	if err != nil {
		return err
	}
	if response != "+OK" {
		return fmt.Errorf("SET: unexpected reply %q", response)
	}
	return nil
}

func setMembers() []string {
	members := make([]string, setSize)
	for i := range members {
		members[i] = fmt.Sprintf("member:%02d", i)
	}
	return members
}

func (r *redisClient) seedSet() error {
	response, err := r.command(append([]string{"SADD", setName}, setMembers()...)...)
	if err != nil {
		return err
	}
	if response != fmt.Sprintf(":%d", setSize) {
		return fmt.Errorf("SADD: unexpected reply %q", response)
	}
	return nil
}

func (r *redisClient) checkMembers(expected []string) error {
	header, err := r.command(members, setName)
	if err != nil {
		return err
	}
	if header != fmt.Sprintf("*%d", setSize) {
		return fmt.Errorf("SMEMBERS: unexpected reply %q", header)
	}
	actual := make(map[string]bool, setSize)
	for range setSize {
		line, err := r.line()
		if err != nil {
			return err
		}
		item, err := r.bulk(line, len(expected[0]))
		if err != nil {
			return err
		}
		actual[item] = true
	}
	for _, member := range expected {
		if !actual[member] {
			return errors.New("incorrect SMEMBERS readback")
		}
	}
	return nil
}

type dynamoClient struct {
	url       string
	client    *http.Client
	transport *http.Transport
}

func openDynamo(port int, timeout time.Duration) dynamoClient {
	transport := &http.Transport{DisableCompression: true}
	return dynamoClient{url: "http://" + address(port), transport: transport,
		client: &http.Client{Transport: transport, Timeout: timeout,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
}

func (d dynamoClient) call(ctx context.Context, op string, args map[string]any, out any) error {
	args["TableName"] = tableName
	payload, err := json.Marshal(args)
	if err != nil {
		return fmt.Errorf("encode DynamoDB %s: %w", op, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.url+"/", bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("prepare DynamoDB %s: %w", op, err)
	}
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("X-Amz-Target", "DynamoDB_20120810."+op)
	response, err := d.client.Do(req)
	if err != nil {
		return fmt.Errorf("DynamoDB %s: %w", op, err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		const maxError = 300
		body, _ := io.ReadAll(io.LimitReader(response.Body, maxError))
		return fmt.Errorf("DynamoDB %s: HTTP %d: %q", op, response.StatusCode, body)
	}
	if out == nil {
		out = new(map[string]any)
	}
	if err := json.NewDecoder(response.Body).Decode(out); err != nil {
		return fmt.Errorf("decode DynamoDB %s: %w", op, err)
	}
	// Read to EOF so HTTP can reuse the connection even with a fragmented body.
	if _, err := io.Copy(io.Discard, response.Body); err != nil {
		return fmt.Errorf("read DynamoDB %s: %w", op, err)
	}
	return nil
}

func (d dynamoClient) create(ctx context.Context) error {
	return d.call(ctx, "CreateTable", map[string]any{
		"BillingMode":          "PAY_PER_REQUEST",
		"AttributeDefinitions": []map[string]string{{"AttributeName": "id", "AttributeType": "S"}},
		"KeySchema":            []map[string]string{{"AttributeName": "id", "KeyType": "HASH"}},
	}, nil)
}

type attr struct {
	S string
}

func (d dynamoClient) put(ctx context.Context, key, value string) error {
	return d.call(ctx, putItem, map[string]any{"Item": map[string]attr{"id": {S: key}, "value": {S: value}}}, nil)
}

func (d dynamoClient) get(ctx context.Context, key string) (string, error) {
	var out struct {
		Item map[string]attr
	}
	err := d.call(ctx, getItem, map[string]any{
		"Key": map[string]attr{"id": {S: key}}, "ConsistentRead": true,
	}, &out)
	if err != nil {
		return "", err
	}
	value, ok := out.Item["value"]
	if out.Item["id"].S != key || !ok {
		return "", errors.New("incorrect GetItem readback")
	}
	return value.S, nil
}

func (d dynamoClient) check(ctx context.Context, key, expected string) error {
	value, err := d.get(ctx, key)
	if err != nil {
		return err
	}
	if value != expected {
		return fmt.Errorf("incorrect GetItem value for %q", key)
	}
	return nil
}
