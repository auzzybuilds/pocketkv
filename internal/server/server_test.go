package server

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/verkstaddev/pocketkv/internal/resp"
	"github.com/verkstaddev/pocketkv/internal/store"
)

type testClient struct {
	conn net.Conn
	r    *bufio.Reader
	w    *bufio.Writer
}

func startTestServer(t testing.TB, opts Options) (*Server, string) {
	t.Helper()
	if opts.Addr == "" {
		opts.Addr = "127.0.0.1:0"
	}
	if opts.SweepInterval == 0 {
		opts.SweepInterval = 20 * time.Millisecond
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv, err := New(opts)
	if err != nil {
		listener.Close()
		t.Fatalf("New: %v", err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- srv.Serve(listener) }()
	t.Cleanup(func() {
		if err := srv.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
		select {
		case err := <-serveDone:
			if err != nil {
				t.Errorf("Serve: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Errorf("Serve did not return after Close")
		}
	})
	return srv, listener.Addr().String()
}

func dialTest(t *testing.T, addr string) *testClient {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	client := &testClient{
		conn: conn,
		r:    bufio.NewReaderSize(conn, 64*1024),
		w:    bufio.NewWriterSize(conn, 64*1024),
	}
	t.Cleanup(func() { _ = conn.Close() })
	return client
}

func (c *testClient) send(t *testing.T, args ...string) resp.Value {
	t.Helper()
	if _, err := c.w.Write(resp.EncodeCommand(args)); err != nil {
		t.Fatalf("write %v: %v", args, err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatalf("flush %v: %v", args, err)
	}
	reply, err := resp.ReadValue(c.r)
	if err != nil {
		t.Fatalf("read reply for %v: %v", args, err)
	}
	return reply
}

func expectSimple(t *testing.T, reply resp.Value, want string) {
	t.Helper()
	if reply.Type != resp.SimpleString || reply.Str != want {
		t.Fatalf("reply = %#v, want simple %q", reply, want)
	}
}

func expectBulk(t *testing.T, reply resp.Value, want string) {
	t.Helper()
	if reply.Type != resp.BulkString || reply.Null || reply.Str != want {
		t.Fatalf("reply = %#v, want bulk %q", reply, want)
	}
}

func expectNull(t *testing.T, reply resp.Value) {
	t.Helper()
	if reply.Type != resp.BulkString || !reply.Null {
		t.Fatalf("reply = %#v, want null bulk", reply)
	}
}

func expectInt(t *testing.T, reply resp.Value, want int64) {
	t.Helper()
	if reply.Type != resp.Integer || reply.Int != want {
		t.Fatalf("reply = %#v, want integer %d", reply, want)
	}
}

func expectError(t *testing.T, reply resp.Value, contains string) {
	t.Helper()
	if reply.Type != resp.Error || !strings.Contains(reply.Str, contains) {
		t.Fatalf("reply = %#v, want error containing %q", reply, contains)
	}
}

func expectArrayBulk(t *testing.T, reply resp.Value, want []string) {
	t.Helper()
	if reply.Type != resp.Array || len(reply.Array) != len(want) {
		t.Fatalf("reply = %#v, want array of %d", reply, len(want))
	}
	for i, item := range reply.Array {
		expectBulk(t, item, want[i])
	}
}

func TestBasicCommands(t *testing.T) {
	_, addr := startTestServer(t, Options{})
	c := dialTest(t, addr)

	expectSimple(t, c.send(t, "PING"), "PONG")
	expectBulk(t, c.send(t, "PING", "hello"), "hello")
	expectBulk(t, c.send(t, "ECHO", "hello"), "hello")
	expectError(t, c.send(t, "PING", "a", "b"), "wrong number of arguments")
	expectError(t, c.send(t, "ECHO"), "wrong number of arguments")

	expectNull(t, c.send(t, "GET", "alpha"))
	expectSimple(t, c.send(t, "SET", "alpha", "beta"), "OK")
	expectBulk(t, c.send(t, "GET", "alpha"), "beta")
	expectSimple(t, c.send(t, "TYPE", "alpha"), "string")
	expectSimple(t, c.send(t, "TYPE", "missing"), "none")

	expectNull(t, c.send(t, "SET", "alpha", "ignored", "NX"))
	expectBulk(t, c.send(t, "GET", "alpha"), "beta")
	expectNull(t, c.send(t, "SET", "missing", "v", "XX"))
	expectBulk(t, c.send(t, "SET", "alpha", "new", "GET"), "beta")
	expectBulk(t, c.send(t, "GET", "alpha"), "new")
	expectNull(t, c.send(t, "SET", "brand-new", "v", "GET"))
	expectBulk(t, c.send(t, "SET", "alpha", "not-applied", "NX", "GET"), "new")
	expectBulk(t, c.send(t, "GET", "alpha"), "new")

	expectSimple(t, c.send(t, "SET", "empty", ""), "OK")
	expectBulk(t, c.send(t, "GET", "empty"), "")
	expectInt(t, c.send(t, "EXISTS", "empty"), 1)

	expectError(t, c.send(t, "SET", "k", "v", "EX", "0"), "invalid expire time")
	expectError(t, c.send(t, "SET", "k", "v", "PX", "-1"), "invalid expire time")
	expectError(t, c.send(t, "SET", "k", "v", "EX", "abc"), "invalid expire time")
	expectError(t, c.send(t, "SET", "k", "v", "NX", "XX"), "syntax error")
	expectError(t, c.send(t, "SET", "k", "v", "EX", "10", "PX", "100"), "syntax error")
	expectError(t, c.send(t, "SET", "k", "v", "KEEPTTL", "EX", "10"), "syntax error")
	expectError(t, c.send(t, "SET", "k", "v", "BOGUS"), "syntax error")
	expectError(t, c.send(t, "SET", "", "v"), "key must not be empty")
	expectError(t, c.send(t, "GET", strings.Repeat("k", 513)), "at most 512")

	expectSimple(t, c.send(t, "MSET", "k1", "v1", "k2", "v2", "k3", "v3"), "OK")
	reply := c.send(t, "MGET", "k1", "missing", "k3", "k2")
	if reply.Type != resp.Array || len(reply.Array) != 4 || reply.Array[0].Str != "v1" || !reply.Array[1].Null || reply.Array[2].Str != "v3" || reply.Array[3].Str != "v2" {
		t.Fatalf("MGET = %#v", reply)
	}
	expectError(t, c.send(t, "MSET", "k1", "v1", "k2"), "wrong number of arguments")
	expectInt(t, c.send(t, "EXISTS", "k1", "k1", "missing", "k2"), 3)
	expectInt(t, c.send(t, "DEL", "k1", "k1", "missing"), 1)
	expectInt(t, c.send(t, "EXISTS", "k1"), 0)

	expectInt(t, c.send(t, "INCR", "counter"), 1)
	expectInt(t, c.send(t, "INCR", "counter"), 2)
	expectInt(t, c.send(t, "DECR", "counter"), 1)
	expectBulk(t, c.send(t, "GET", "counter"), "1")
	expectSimple(t, c.send(t, "SET", "notint", "hello"), "OK")
	expectError(t, c.send(t, "INCR", "notint"), "not an integer")
	expectError(t, c.send(t, "DECR", "counter", "extra"), "wrong number of arguments")

	expectError(t, c.send(t, "BOGUS", "x"), "unknown command 'bogus'")
	expectSimple(t, c.send(t, "FLUSHDB"), "OK")
	expectInt(t, c.send(t, "DBSIZE"), 0)

	expectSimple(t, c.send(t, "QUIT"), "OK")
	if _, err := c.r.ReadByte(); !errors.Is(err, io.EOF) {
		t.Fatalf("expected connection close after QUIT, got %v", err)
	}
}

func TestExpiryCommands(t *testing.T) {
	_, addr := startTestServer(t, Options{})
	c := dialTest(t, addr)

	expectInt(t, c.send(t, "TTL", "missing"), -2)
	expectInt(t, c.send(t, "PTTL", "missing"), -2)
	expectSimple(t, c.send(t, "SET", "k", "v"), "OK")
	expectInt(t, c.send(t, "TTL", "k"), -1)
	expectInt(t, c.send(t, "PTTL", "k"), -1)
	expectInt(t, c.send(t, "PERSIST", "k"), 0)
	expectInt(t, c.send(t, "PEXPIRE", "missing", "1000"), 0)

	expectInt(t, c.send(t, "EXPIRE", "k", "60"), 1)
	expectInt(t, c.send(t, "PERSIST", "k"), 1)
	expectInt(t, c.send(t, "TTL", "k"), -1)

	expectInt(t, c.send(t, "PEXPIRE", "k", "60000"), 1)
	reply := c.send(t, "PTTL", "k")
	if reply.Type != resp.Integer || reply.Int <= 0 || reply.Int > 60000 {
		t.Fatalf("PTTL = %#v", reply)
	}
	reply = c.send(t, "TTL", "k")
	if reply.Type != resp.Integer || reply.Int < 59 || reply.Int > 60 {
		t.Fatalf("TTL = %#v", reply)
	}
	expectInt(t, c.send(t, "PEXPIREAT", "k", "1"), 1)
	expectNull(t, c.send(t, "GET", "k"))

	expectSimple(t, c.send(t, "SET", "k", "v", "PX", "40"), "OK")
	expectInt(t, c.send(t, "PERSIST", "k"), 1)
	expectInt(t, c.send(t, "PTTL", "k"), -1)

	expectSimple(t, c.send(t, "SET", "k", "v", "PX", "5000"), "OK")
	expectSimple(t, c.send(t, "SET", "k", "v2", "KEEPTTL"), "OK")
	reply = c.send(t, "PTTL", "k")
	if reply.Type != resp.Integer || reply.Int <= 4000 || reply.Int > 5000 {
		t.Fatalf("PTTL after KEEPTTL = %#v", reply)
	}

	expectSimple(t, c.send(t, "SET", "short", "v", "PX", "30"), "OK")
	time.Sleep(60 * time.Millisecond)
	expectNull(t, c.send(t, "GET", "short"))
	expectInt(t, c.send(t, "EXISTS", "short"), 0)

	expectInt(t, c.send(t, "EXPIREAT", "k", "1"), 1)
	expectNull(t, c.send(t, "GET", "k"))
	expectError(t, c.send(t, "EXPIRE", "k", "abc"), "not an integer")
	expectInt(t, c.send(t, "EXPIRE", "missing", "10"), 0)
	expectInt(t, c.send(t, "PERSIST", "missing"), 0)
	expectError(t, c.send(t, "EXPIRE", "k"), "wrong number of arguments")
}

func TestKeysScanAndInfo(t *testing.T) {
	_, addr := startTestServer(t, Options{DataDir: t.TempDir(), AppendOnly: true})
	c := dialTest(t, addr)

	for i := 0; i < 12; i++ {
		expectSimple(t, c.send(t, "SET", fmt.Sprintf("user:%d", i), "v"), "OK")
	}
	expectSimple(t, c.send(t, "SET", "order:1", "v"), "OK")
	expectArrayBulk(t, c.send(t, "KEYS", "user:1?"), []string{"user:10", "user:11"})
	expectArrayBulk(t, c.send(t, "KEYS", "user:[0-2]"), []string{"user:0", "user:1", "user:2"})
	expectError(t, c.send(t, "KEYS", "[bad"), "invalid pattern")
	expectError(t, c.send(t, "KEYS"), "wrong number of arguments")

	seen := map[string]bool{}
	cursor := "0"
	for {
		reply := c.send(t, "SCAN", cursor, "MATCH", "user:*", "COUNT", "5")
		if reply.Type != resp.Array || len(reply.Array) != 2 || reply.Array[0].Type != resp.BulkString || reply.Array[1].Type != resp.Array {
			t.Fatalf("SCAN reply = %#v", reply)
		}
		for _, item := range reply.Array[1].Array {
			if seen[item.Str] {
				t.Fatalf("duplicate SCAN key %q", item.Str)
			}
			seen[item.Str] = true
		}
		cursor = reply.Array[0].Str
		if cursor == "0" {
			break
		}
	}
	if len(seen) != 12 {
		t.Fatalf("SCAN found %d keys, want 12", len(seen))
	}
	expectError(t, c.send(t, "SCAN", "abc"), "invalid cursor")
	expectError(t, c.send(t, "SCAN", "0", "COUNT", "0"), "COUNT must be a positive integer")
	expectError(t, c.send(t, "SCAN", "0", "BOGUS"), "syntax error")
	expectError(t, c.send(t, "SCAN", "0", "MATCH"), "syntax error")

	info := c.send(t, "INFO")
	if info.Type != resp.BulkString {
		t.Fatalf("INFO reply type = %v", info.Type)
	}
	for _, want := range []string{
		"pocketkv_version:1.0.0",
		"connected_clients:1",
		"total_commands_processed:",
		"aof_enabled:1",
		"aof_fsync:everysec",
		"db0:keys=13,expires=0",
	} {
		if !strings.Contains(info.Str, want) {
			t.Errorf("INFO missing %q:\n%s", want, info.Str)
		}
	}
	expectError(t, c.send(t, "INFO", "server", "extra"), "wrong number of arguments")
}

func TestPipeliningPartialWritesAndProtocolErrors(t *testing.T) {
	_, addr := startTestServer(t, Options{})
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	// 50 pipelined commands in one write.
	var batch []byte
	for i := 0; i < 50; i++ {
		batch = append(batch, resp.EncodeCommand([]string{"ECHO", fmt.Sprintf("msg-%d", i)})...)
	}
	if _, err := conn.Write(batch); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(conn)
	for i := 0; i < 50; i++ {
		reply, err := resp.ReadValue(reader)
		if err != nil {
			t.Fatalf("pipeline reply %d: %v", i, err)
		}
		expectBulk(t, reply, fmt.Sprintf("msg-%d", i))
	}

	// One command split across two TCP writes.
	wire := resp.EncodeCommand([]string{"SET", "split", "value"})
	if _, err := conn.Write(wire[:7]); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	if _, err := conn.Write(wire[7:]); err != nil {
		t.Fatal(err)
	}
	reply, err := resp.ReadValue(reader)
	if err != nil {
		t.Fatal(err)
	}
	expectSimple(t, reply, "OK")

	// Inline command.
	if _, err := conn.Write([]byte("PING\r\n")); err != nil {
		t.Fatal(err)
	}
	reply, err = resp.ReadValue(reader)
	if err != nil {
		t.Fatal(err)
	}
	expectSimple(t, reply, "PONG")

	// Binary-safe value with CRLF and NUL bytes.
	binaryValue := string([]byte{0, 'a', '\r', '\n', 0, 'b'})
	reply = (&testClient{conn: conn, r: reader, w: bufio.NewWriter(conn)}).send(t, "SET", "binary", binaryValue)
	expectSimple(t, reply, "OK")

	// Inline command with binary-ish spaces splits on whitespace.
	if _, err := conn.Write([]byte("SET inline-key inline-value\r\n")); err != nil {
		t.Fatal(err)
	}
	reply, err = resp.ReadValue(reader)
	if err != nil {
		t.Fatal(err)
	}
	expectSimple(t, reply, "OK")

	// Protocol error: read an error reply, then the server closes the connection.
	if _, err := conn.Write([]byte("*2\r\n$4\r\nECHO\r\n+notbulk\r\n")); err != nil {
		t.Fatal(err)
	}
	reply, err = resp.ReadValue(reader)
	if err != nil {
		t.Fatal(err)
	}
	expectError(t, reply, "Protocol error")
	if _, err := reader.ReadByte(); !errors.Is(err, io.EOF) {
		t.Fatalf("connection not closed after protocol error: %v", err)
	}
}

func TestConcurrentClients(t *testing.T) {
	_, addr := startTestServer(t, Options{})
	const clients = 20
	const perClient = 100
	var wg sync.WaitGroup
	errCh := make(chan error, clients*2)

	for ci := 0; ci < clients; ci++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
			if err != nil {
				errCh <- err
				return
			}
			defer conn.Close()
			c := &testClient{conn: conn, r: bufio.NewReader(conn), w: bufio.NewWriter(conn)}
			for i := 0; i < perClient; i++ {
				// Pipeline two commands: INCR + SET; read both replies.
				if _, err := c.w.Write(resp.EncodeCommand([]string{"INCR", "shared-counter"})); err != nil {
					errCh <- err
					return
				}
				if _, err := c.w.Write(resp.EncodeCommand([]string{"SET", fmt.Sprintf("client:%d:%d", id, i), "v"})); err != nil {
					errCh <- err
					return
				}
				if err := c.w.Flush(); err != nil {
					errCh <- err
					return
				}
				incr, err := resp.ReadValue(c.r)
				if err != nil {
					errCh <- err
					return
				}
				if incr.Type != resp.Integer {
					errCh <- fmt.Errorf("INCR reply for client %d: %#v", id, incr)
					return
				}
				set, err := resp.ReadValue(c.r)
				if err != nil {
					errCh <- err
					return
				}
				if set.Type != resp.SimpleString || set.Str != "OK" {
					errCh <- fmt.Errorf("SET reply for client %d: %#v", id, set)
					return
				}
			}
		}(ci)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	c := dialTest(t, addr)
	expectBulk(t, c.send(t, "GET", "shared-counter"), strconv.Itoa(clients*perClient))
	expectInt(t, c.send(t, "DBSIZE"), int64(clients*perClient+1))
	info := c.send(t, "INFO")
	if !strings.Contains(info.Str, "total_connections_received:21") {
		t.Errorf("INFO connections:\n%s", info.Str)
	}
}

func TestSnapshotPersistenceWithoutAOF(t *testing.T) {
	dir := t.TempDir()
	srv, addr := startTestServer(t, Options{DataDir: dir, AppendOnly: false})
	c := dialTest(t, addr)
	expectSimple(t, c.send(t, "SET", "persisted", "value"), "OK")
	expectSimple(t, c.send(t, "SET", "with-ttl", "value", "PX", "60000"), "OK")
	expectSimple(t, c.send(t, "SET", "expired", "value", "PX", "1"), "OK")
	expectInt(t, c.send(t, "INCR", "counter"), 1)
	time.Sleep(10 * time.Millisecond)
	expectSimple(t, c.send(t, "SAVE"), "OK")

	info := c.send(t, "INFO")
	if !strings.Contains(info.Str, "aof_enabled:0") {
		t.Errorf("INFO without AOF:\n%s", info.Str)
	}
	if err := srv.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, snapshotFilename)); err != nil {
		t.Fatalf("snapshot missing: %v", err)
	}

	_, addr2 := startTestServer(t, Options{DataDir: dir, AppendOnly: false})
	c2 := dialTest(t, addr2)
	expectBulk(t, c2.send(t, "GET", "persisted"), "value")
	expectNull(t, c2.send(t, "GET", "expired"))
	expectBulk(t, c2.send(t, "GET", "counter"), "1")
	ttl := c2.send(t, "PTTL", "with-ttl")
	if ttl.Type != resp.Integer || ttl.Int <= 0 || ttl.Int > 60000 {
		t.Fatalf("restored PTTL = %#v", ttl)
	}
	expectError(t, c2.send(t, "REWRITEAOF"), "not enabled")
}

func TestAOFPersistenceFullLifecycle(t *testing.T) {
	dir := t.TempDir()
	opts := Options{DataDir: dir, AppendOnly: true, AppendFsync: "always"}

	srv, addr := startTestServer(t, opts)
	c := dialTest(t, addr)
	expectSimple(t, c.send(t, "SET", "keep", "v1"), "OK")
	expectSimple(t, c.send(t, "SET", "delete-me", "v"), "OK")
	expectSimple(t, c.send(t, "SET", "ttl-key", "v", "PX", "60000"), "OK")
	expectSimple(t, c.send(t, "SET", "short", "v", "PX", "20"), "OK")
	expectInt(t, c.send(t, "INCR", "counter"), 1)
	expectInt(t, c.send(t, "INCR", "counter"), 2)
	expectSimple(t, c.send(t, "MSET", "m1", "a", "m2", "b"), "OK")
	expectSimple(t, c.send(t, "SAVE"), "OK")
	time.Sleep(40 * time.Millisecond)
	expectNull(t, c.send(t, "GET", "short"))
	if err := srv.Close(); err != nil {
		t.Fatalf("Close first server: %v", err)
	}

	aofPath := filepath.Join(dir, aofFilename)
	before, err := os.ReadFile(aofPath)
	if err != nil {
		t.Fatalf("read aof: %v", err)
	}

	// Second server: AOF is the source of truth; expired keys stay gone.
	srv2, addr2 := startTestServer(t, opts)
	c2 := dialTest(t, addr2)
	expectBulk(t, c2.send(t, "GET", "keep"), "v1")
	expectBulk(t, c2.send(t, "GET", "counter"), "2")
	expectBulk(t, c2.send(t, "GET", "m2"), "b")
	expectNull(t, c2.send(t, "GET", "short"))
	ttl := c2.send(t, "PTTL", "ttl-key")
	if ttl.Type != resp.Integer || ttl.Int <= 0 || ttl.Int > 60000 {
		t.Fatalf("replayed PTTL = %#v", ttl)
	}

	// Delete a key that exists in the snapshot, then compact the AOF.
	expectInt(t, c2.send(t, "DEL", "delete-me", "keep"), 2)
	expectInt(t, c2.send(t, "EXPIRE", "ttl-key", "100"), 1)
	expectSimple(t, c2.send(t, "SET", "after-rewrite", "yes"), "OK")
	expectSimple(t, c2.send(t, "REWRITEAOF"), "OK")
	after, err := os.ReadFile(aofPath)
	if err != nil {
		t.Fatalf("read aof after rewrite: %v", err)
	}
	if len(after) >= len(before) {
		t.Fatalf("rewrite did not shrink aof: before=%d after=%d", len(before), len(after))
	}
	if strings.Contains(string(after), "delete-me") {
		t.Fatalf("rewritten AOF still contains deleted key:\n%s", after)
	}
	ttl = c2.send(t, "PTTL", "ttl-key")
	if ttl.Type != resp.Integer || ttl.Int <= 0 || ttl.Int > 100000 {
		t.Fatalf("rewritten PTTL = %#v", ttl)
	}
	if err := srv2.Close(); err != nil {
		t.Fatalf("Close second server: %v", err)
	}

	// Third server: rewritten AOF only. The stale snapshot must not resurrect
	// keys that were deleted before the rewrite.
	srv3, addr3 := startTestServer(t, opts)
	c3 := dialTest(t, addr3)
	expectNull(t, c3.send(t, "GET", "keep"))
	expectNull(t, c3.send(t, "GET", "delete-me"))
	expectBulk(t, c3.send(t, "GET", "after-rewrite"), "yes")
	expectBulk(t, c3.send(t, "GET", "counter"), "2")
	ttl = c3.send(t, "PTTL", "ttl-key")
	if ttl.Type != resp.Integer || ttl.Int <= 0 || ttl.Int > 100000 {
		t.Fatalf("third server PTTL = %#v", ttl)
	}
	_ = srv3
}

func TestTruncatedAOFTailIsRepaired(t *testing.T) {
	dir := t.TempDir()
	opts := Options{DataDir: dir, AppendOnly: true, AppendFsync: "always"}

	srv, addr := startTestServer(t, opts)
	c := dialTest(t, addr)
	expectSimple(t, c.send(t, "SET", "good", "1"), "OK")
	expectSimple(t, c.send(t, "SET", "second", "2"), "OK")
	if err := srv.Close(); err != nil {
		t.Fatal(err)
	}
	aofPath := filepath.Join(dir, aofFilename)
	good, err := os.ReadFile(aofPath)
	if err != nil {
		t.Fatal(err)
	}
	// Append an incomplete third command, as if the process died mid-write.
	f, err := os.OpenFile(aofPath, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString("*3\r\n$3\r\nSET\r\n$4\r\nlost\r\n$5\r\nva"); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	srv2, addr2 := startTestServer(t, opts)
	c2 := dialTest(t, addr2)
	expectBulk(t, c2.send(t, "GET", "good"), "1")
	expectBulk(t, c2.send(t, "GET", "second"), "2")
	expectNull(t, c2.send(t, "GET", "lost"))
	expectSimple(t, c2.send(t, "SET", "third", "3"), "OK")
	if err := srv2.Close(); err != nil {
		t.Fatal(err)
	}

	repaired, err := os.ReadFile(aofPath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(string(repaired), string(good)) {
		t.Fatalf("repaired AOF does not start with the good prefix")
	}
	if strings.Contains(string(repaired), "lost") {
		t.Fatalf("repaired AOF still contains torn tail")
	}

	srv3, addr3 := startTestServer(t, opts)
	c3 := dialTest(t, addr3)
	expectBulk(t, c3.send(t, "GET", "good"), "1")
	expectBulk(t, c3.send(t, "GET", "third"), "3")
	_ = srv3
}

func TestSnapshotSeedsFreshAOFAfterDeletion(t *testing.T) {
	dir := t.TempDir()
	opts := Options{DataDir: dir, AppendOnly: true, AppendFsync: "always"}

	srv, addr := startTestServer(t, opts)
	c := dialTest(t, addr)
	expectSimple(t, c.send(t, "SET", "seeded", "value"), "OK")
	expectInt(t, c.send(t, "INCR", "n"), 1)
	expectSimple(t, c.send(t, "SAVE"), "OK")
	if err := srv.Close(); err != nil {
		t.Fatal(err)
	}
	// Simulate losing the AOF while the snapshot remains.
	if err := os.Remove(filepath.Join(dir, aofFilename)); err != nil {
		t.Fatal(err)
	}

	srv2, addr2 := startTestServer(t, opts)
	c2 := dialTest(t, addr2)
	expectBulk(t, c2.send(t, "GET", "seeded"), "value")
	expectBulk(t, c2.send(t, "GET", "n"), "1")
	expectInt(t, c2.send(t, "DEL", "seeded"), 1)
	if err := srv2.Close(); err != nil {
		t.Fatal(err)
	}

	// The fresh AOF was seeded from the snapshot and then logged DEL, so the
	// next restart must not bring the deleted key back.
	srv3, addr3 := startTestServer(t, opts)
	c3 := dialTest(t, addr3)
	expectNull(t, c3.send(t, "GET", "seeded"))
	expectBulk(t, c3.send(t, "GET", "n"), "1")
	_ = srv3
}

func TestCorruptSnapshotFailsStartup(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, snapshotFilename)
	entries := []store.Entry{{Key: "k", Value: []byte("v")}}
	if err := writeSnapshot(path, entries); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 0xff
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := New(Options{DataDir: dir, AppendOnly: false}); err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("New with corrupt snapshot err = %v, want checksum error", err)
	}
}

func TestAOFReplayRejectsUnknownCommand(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, aofFilename)
	content := string(resp.EncodeCommand([]string{"BOGUS", "x"})) + string(resp.EncodeCommand([]string{"SET", "k", "v"}))
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := New(Options{DataDir: dir, AppendOnly: true}); err == nil || !strings.Contains(err.Error(), "unknown command") {
		t.Fatalf("New with bad AOF err = %v, want unknown command", err)
	}
}

func TestMaxClientsAndShutdown(t *testing.T) {
	srv, addr := startTestServer(t, Options{MaxConns: 2})
	c1 := dialTest(t, addr)
	c2 := dialTest(t, addr)
	expectSimple(t, c1.send(t, "PING"), "PONG")
	expectSimple(t, c2.send(t, "PING"), "PONG")

	conn3, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn3.Close()
	reply, err := resp.ReadValue(bufio.NewReader(conn3))
	if err != nil {
		t.Fatalf("read max-clients reply: %v", err)
	}
	expectError(t, reply, "max number of clients reached")

	if err := srv.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := c1.r.ReadByte(); err == nil {
		t.Fatal("client connection stayed open after server Close")
	}
}

func TestAOFLogsOneCanonicalCommandPerMutation(t *testing.T) {
	dir := t.TempDir()
	opts := Options{DataDir: dir, AppendOnly: true, AppendFsync: "always"}
	srv, addr := startTestServer(t, opts)
	c := dialTest(t, addr)
	expectSimple(t, c.send(t, "SET", "ttl", "value", "PX", "60000"), "OK")
	expectSimple(t, c.send(t, "SET", "plain", "value"), "OK")
	expectInt(t, c.send(t, "INCR", "counter"), 1)
	expectInt(t, c.send(t, "DECR", "counter"), 0)
	if err := srv.Close(); err != nil {
		t.Fatal(err)
	}

	data, err := os.ReadFile(filepath.Join(dir, aofFilename))
	if err != nil {
		t.Fatal(err)
	}
	r := bufio.NewReader(bytes.NewReader(data))
	var commands [][]string
	for {
		args, err := resp.ReadCommand(r)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("parse AOF: %v", err)
		}
		commands = append(commands, args)
	}
	if len(commands) != 4 {
		t.Fatalf("AOF commands = %#v, want 4 single commands", commands)
	}
	for _, args := range commands {
		if args[0] != "SET" {
			t.Fatalf("AOF logged non-SET command: %#v", args)
		}
	}
	if len(commands[0]) != 5 || commands[0][1] != "ttl" || commands[0][3] != "PXAT" {
		t.Fatalf("ttl SET = %#v, want SET ttl value PXAT <ms>", commands[0])
	}
	if len(commands[1]) != 3 || commands[1][1] != "plain" {
		t.Fatalf("plain SET = %#v", commands[1])
	}
	if len(commands[2]) != 3 || commands[2][1] != "counter" || commands[2][2] != "1" {
		t.Fatalf("first counter SET = %#v", commands[2])
	}
	if len(commands[3]) != 3 || commands[3][2] != "0" {
		t.Fatalf("second counter SET = %#v", commands[3])
	}
}

func TestAOFFailureStopsServer(t *testing.T) {
	dir := t.TempDir()
	opts := Options{
		Addr:          "127.0.0.1:0",
		DataDir:       dir,
		AppendOnly:    true,
		AppendFsync:   "always",
		SweepInterval: 20 * time.Millisecond,
	}
	srv, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- srv.Serve(listener) }()
	addr := listener.Addr().String()
	defer func() {
		_ = srv.Close()
	}()

	c := dialTest(t, addr)
	expectSimple(t, c.send(t, "SET", "ok", "1"), "OK")

	// Simulate the AOF becoming unwritable (closed handle).
	srv.aof.mu.Lock()
	if srv.aof.file != nil {
		_ = srv.aof.file.Close()
		srv.aof.file = nil
	}
	srv.aof.mu.Unlock()

	failReply := c.send(t, "SET", "not-persisted", "2")
	expectError(t, failReply, "MISCONF")
	if _, err := c.r.ReadByte(); err == nil {
		t.Fatal("connection stayed open after fatal AOF error")
	}

	select {
	case serveErr := <-serveDone:
		if serveErr == nil || !strings.Contains(serveErr.Error(), "fatal error") {
			t.Fatalf("Serve error = %v, want fatal error", serveErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Serve did not return after fatal AOF error")
	}
	if conn, err := net.DialTimeout("tcp", addr, 200*time.Millisecond); err == nil {
		_ = conn.Close()
		t.Fatal("server accepted a new connection after fatal AOF error")
	}
	if err := srv.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	_, addr2 := startTestServer(t, Options{DataDir: dir, AppendOnly: true, AppendFsync: "always"})
	c2 := dialTest(t, addr2)
	expectBulk(t, c2.send(t, "GET", "ok"), "1")
	// The failed SET changed memory before the AOF append failed, but the
	// server stopped and the restarted process only has the persisted state.
	expectNull(t, c2.send(t, "GET", "not-persisted"))
}

func TestNewRejectsInvalidAppendFsync(t *testing.T) {
	if _, err := New(Options{DataDir: t.TempDir(), AppendOnly: true, AppendFsync: "sometimes"}); err == nil || !strings.Contains(err.Error(), "invalid appendfsync") {
		t.Fatalf("New error = %v, want invalid appendfsync", err)
	}
}

func TestServeReturnsWhenClosedBeforeStart(t *testing.T) {
	srv, err := New(Options{Addr: "127.0.0.1:0"})
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(listener) }()
	select {
	case serveErr := <-done:
		if serveErr != nil {
			t.Fatalf("Serve error = %v, want nil", serveErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Serve did not return after Close before Serve")
	}
	if conn, err := net.DialTimeout("tcp", listener.Addr().String(), 100*time.Millisecond); err == nil {
		_ = conn.Close()
		t.Fatal("listener still accepts connections after Serve returned")
	}
}

func TestPersistenceDisabledErrors(t *testing.T) {
	_, addr := startTestServer(t, Options{})
	c := dialTest(t, addr)
	expectError(t, c.send(t, "SAVE"), "persistence is disabled")
	expectError(t, c.send(t, "REWRITEAOF"), "not enabled")
	expectError(t, c.send(t, "SAVE", "extra"), "wrong number of arguments")
	expectError(t, c.send(t, "REWRITEAOF", "extra"), "wrong number of arguments")
}
