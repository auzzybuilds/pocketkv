// Package server implements the PocketKV TCP server, RESP command handling
// and persistence lifecycle.
package server

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/auzzybuilds/pocketkv/internal/resp"
	"github.com/auzzybuilds/pocketkv/internal/store"
)

const Version = "1.0.0"

// Options configures a Server. Empty Addr defaults to 127.0.0.1:6380.
// An empty DataDir keeps everything in memory and disables persistence.
type Options struct {
	Addr          string
	DataDir       string
	AppendOnly    bool
	AppendFsync   string // "always", "everysec" or "no"
	MaxConns      int
	Logger        *slog.Logger
	SweepInterval time.Duration
}

func (o Options) withDefaults() Options {
	if o.Addr == "" {
		o.Addr = "127.0.0.1:6380"
	}
	if o.AppendFsync == "" {
		o.AppendFsync = "everysec"
	}
	if o.AppendFsync != "always" && o.AppendFsync != "everysec" && o.AppendFsync != "no" {
		o.AppendFsync = "everysec"
	}
	if o.MaxConns <= 0 {
		o.MaxConns = 1024
	}
	if o.Logger == nil {
		o.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if o.SweepInterval <= 0 {
		o.SweepInterval = 250 * time.Millisecond
	}
	return o
}

type Server struct {
	opts      Options
	logger    *slog.Logger
	store     *store.Store
	aof       *aofWriter
	mu        sync.RWMutex // commands hold RLock; SAVE/REWRITEAOF hold Lock
	writeMu   sync.Mutex   // serializes mutations + AOF append order
	startTime time.Time

	stopSweep chan struct{}
	sweepWG   sync.WaitGroup

	listenerMu sync.Mutex
	listener   net.Listener

	connsMu  sync.Mutex
	conns    map[net.Conn]struct{}
	wg       sync.WaitGroup
	closed   atomic.Bool
	closeOne sync.Once
	fatalMu  sync.Mutex
	fatalErr error

	totalConns    atomic.Int64
	totalCommands atomic.Int64
	lastSaveUnix  atomic.Int64
	lastRewrite   atomic.Int64
}

func New(opts Options) (*Server, error) {
	if opts.AppendFsync != "" && opts.AppendFsync != "always" && opts.AppendFsync != "everysec" && opts.AppendFsync != "no" {
		return nil, fmt.Errorf("invalid appendfsync %q: use always, everysec or no", opts.AppendFsync)
	}
	opts = opts.withDefaults()
	s := &Server{
		opts:      opts,
		logger:    opts.Logger,
		store:     store.New(),
		startTime: time.Now(),
		stopSweep: make(chan struct{}),
		conns:     make(map[net.Conn]struct{}),
	}

	if opts.DataDir != "" {
		if err := os.MkdirAll(opts.DataDir, 0o755); err != nil {
			return nil, fmt.Errorf("create data directory: %w", err)
		}
		snapPath := filepath.Join(opts.DataDir, snapshotFilename)
		aofPath := filepath.Join(opts.DataDir, aofFilename)

		loadSnapshotIfPresent := func() error {
			if _, err := os.Stat(snapPath); err == nil {
				loaded, loadErr := loadSnapshot(snapPath, s.store)
				if loadErr != nil {
					return fmt.Errorf("load snapshot: %w", loadErr)
				}
				s.logger.Info("snapshot_loaded", "path", snapPath, "entries", loaded)
			} else if !errors.Is(err, os.ErrNotExist) {
				return err
			}
			return nil
		}

		if opts.AppendOnly {
			info, statErr := os.Stat(aofPath)
			if statErr != nil && !errors.Is(statErr, os.ErrNotExist) {
				return nil, statErr
			}
			hasAOF := statErr == nil && info.Size() > 0
			if hasAOF {
				// The append-only file is the source of truth when it is enabled
				// and has data. A snapshot may be older or may contain keys that
				// were deleted before an AOF rewrite, so it is not replayed on top.
				truncated, replayErr := replayAOF(aofPath, func(args []string) error {
					cmd := strings.ToUpper(args[0])
					reply, _ := s.dispatch(cmd, args, true)
					if reply.Type == resp.Error {
						return errors.New(reply.Str)
					}
					return nil
				})
				if replayErr != nil {
					return nil, fmt.Errorf("load append-only file: %w", replayErr)
				}
				if truncated {
					s.logger.Warn("aof_truncated_tail", "path", aofPath)
				}
				s.logger.Info("aof_loaded", "path", aofPath, "keys", s.store.DBSize())
			} else {
				if err := loadSnapshotIfPresent(); err != nil {
					return nil, err
				}
			}
			writer, err := newAOFWriter(aofPath, opts.AppendFsync)
			if err != nil {
				return nil, fmt.Errorf("open append-only file: %w", err)
			}
			s.aof = writer
			if !hasAOF && s.store.DBSize() > 0 {
				// A fresh AOF seeded from a snapshot must contain the full state
				// so the next restart (AOF-only) is complete.
				if err := writer.Rewrite(s.store.SnapshotEntries()); err != nil {
					_ = writer.Close()
					return nil, fmt.Errorf("seed append-only file from snapshot: %w", err)
				}
			}
			s.logger.Info("aof_opened", "path", aofPath, "fsync", opts.AppendFsync)
		} else {
			if err := loadSnapshotIfPresent(); err != nil {
				return nil, err
			}
		}
	}

	s.sweepWG.Add(1)
	go s.sweepLoop()
	return s, nil
}

func (s *Server) sweepLoop() {
	defer s.sweepWG.Done()
	ticker := time.NewTicker(s.opts.SweepInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			s.store.SweepExpired()
		case <-s.stopSweep:
			return
		}
	}
}

// ListenAndServe listens on Options.Addr and serves clients.
func (s *Server) ListenAndServe() error {
	listener, err := net.Listen("tcp", s.opts.Addr)
	if err != nil {
		return err
	}
	return s.Serve(listener)
}

// Serve accepts connections on listener until Close is called or the listener
// fails.
func (s *Server) Serve(listener net.Listener) error {
	s.listenerMu.Lock()
	s.listener = listener
	alreadyClosed := s.closed.Load()
	s.listenerMu.Unlock()
	if alreadyClosed {
		// Close ran before Serve could register the listener.
		_ = listener.Close()
		return nil
	}
	s.logger.Info("server_listening", "addr", listener.Addr().String())

	for {
		conn, err := listener.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) || s.closed.Load() {
				if fatalErr := s.fatalError(); fatalErr != nil {
					return fmt.Errorf("server stopped after fatal error: %w", fatalErr)
				}
				return nil
			}
			if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
				continue
			}
			return err
		}
		if !s.addConn(conn) {
			_, _ = conn.Write([]byte("-ERR max number of clients reached\r\n"))
			_ = conn.Close()
			continue
		}
		s.totalConns.Add(1)
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			defer s.removeConn(conn)
			defer conn.Close()
			s.handleConn(conn)
		}()
	}
}

func (s *Server) addConn(conn net.Conn) bool {
	s.connsMu.Lock()
	defer s.connsMu.Unlock()
	if len(s.conns) >= s.opts.MaxConns {
		return false
	}
	s.conns[conn] = struct{}{}
	return true
}

func (s *Server) removeConn(conn net.Conn) {
	s.connsMu.Lock()
	delete(s.conns, conn)
	s.connsMu.Unlock()
}

func (s *Server) connectedClients() int {
	s.connsMu.Lock()
	defer s.connsMu.Unlock()
	return len(s.conns)
}

func (s *Server) handleConn(conn net.Conn) {
	reader := bufio.NewReaderSize(conn, 64*1024)
	writer := bufio.NewWriterSize(conn, 64*1024)

	for {
		if s.fatalError() != nil {
			s.stopAccepting()
			return
		}
		args, err := resp.ReadCommand(reader)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return
			}
			if resp.IsProtocolError(err) {
				_ = resp.WriteValue(writer, resp.Err("ERR Protocol error: "+err.Error()))
				_ = writer.Flush()
				return
			}
			return
		}
		if len(args) == 0 {
			continue
		}
		s.totalCommands.Add(1)
		reply, closeAfter := s.execute(args)
		if err := resp.WriteValue(writer, reply); err != nil {
			return
		}
		if closeAfter || reader.Buffered() == 0 {
			if err := writer.Flush(); err != nil {
				return
			}
		} else {
			buffered, _ := reader.Peek(reader.Buffered())
			if !resp.HasCompleteCommand(buffered) {
				if err := writer.Flush(); err != nil {
					return
				}
			}
		}
		if closeAfter {
			return
		}
		if s.fatalError() != nil {
			// The error reply is flushed; stop accepting new work and end this connection.
			s.stopAccepting()
			return
		}
	}
}

// Close stops accepting clients, closes active connections, waits for handlers
// and flushes the append-only file.
func (s *Server) Close() error {
	var firstErr error
	s.closeOne.Do(func() {
		s.closed.Store(true)
		close(s.stopSweep)
		s.sweepWG.Wait()

		s.listenerMu.Lock()
		listener := s.listener
		s.listenerMu.Unlock()
		if listener != nil {
			if err := listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
				firstErr = err
			}
		}

		s.connsMu.Lock()
		for conn := range s.conns {
			_ = conn.Close()
		}
		s.connsMu.Unlock()
		s.wg.Wait()

		if s.aof != nil {
			if err := s.aof.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		s.logger.Info("server_stopped")
	})
	return firstErr
}

func isWriteCommand(cmd string) bool {
	switch cmd {
	case "SET", "MSET", "DEL", "INCR", "DECR", "EXPIRE", "PEXPIRE", "EXPIREAT", "PEXPIREAT", "PERSIST", "FLUSHDB":
		return true
	default:
		return false
	}
}

// execute takes the command locks and routes the request.
func (s *Server) execute(args []string) (resp.Value, bool) {
	if s.fatalError() != nil {
		return resp.Err("MISCONF Errors writing to the append-only file"), false
	}
	if s.aof != nil {
		// A background everysec fsync can fail while the server is idle.
		// Surface it on the next command, including reads, and fail stop.
		if err := s.aof.Err(); err != nil {
			return s.aofFailure(err), false
		}
	}
	cmd := strings.ToUpper(args[0])
	switch cmd {
	case "SAVE":
		return s.handleSave(args), false
	case "REWRITEAOF":
		return s.handleRewriteAOF(args), false
	case "QUIT":
		if len(args) != 1 {
			return arityError("quit"), false
		}
		return resp.Simple("OK"), true
	}

	s.mu.RLock()
	defer s.mu.RUnlock()
	if isWriteCommand(cmd) {
		s.writeMu.Lock()
		defer s.writeMu.Unlock()
	}
	return s.dispatch(cmd, args, false)
}

func (s *Server) handleSave(args []string) resp.Value {
	if len(args) != 1 {
		return arityError("save")
	}
	if s.opts.DataDir == "" {
		return resp.Err("ERR persistence is disabled")
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	entries := s.store.SnapshotEntries()
	path := filepath.Join(s.opts.DataDir, snapshotFilename)
	if err := writeSnapshot(path, entries); err != nil {
		s.logger.Error("snapshot_failed", "error", err)
		return resp.Err("ERR could not write snapshot: " + err.Error())
	}
	s.lastSaveUnix.Store(time.Now().Unix())
	s.logger.Info("snapshot_saved", "path", path, "entries", len(entries))
	return resp.Simple("OK")
}

func (s *Server) handleRewriteAOF(args []string) resp.Value {
	if len(args) != 1 {
		return arityError("rewriteaof")
	}
	if s.aof == nil || s.opts.DataDir == "" || !s.opts.AppendOnly {
		return resp.Err("ERR append-only file is not enabled")
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	entries := s.store.SnapshotEntries()
	if err := s.aof.Rewrite(entries); err != nil {
		s.logger.Error("aof_rewrite_failed", "error", err)
		return resp.Err("ERR could not rewrite append-only file: " + err.Error())
	}
	s.lastRewrite.Store(time.Now().Unix())
	s.logger.Info("aof_rewritten", "entries", len(entries))
	return resp.Simple("OK")
}

func arityError(cmd string) resp.Value {
	return resp.Err("ERR wrong number of arguments for '" + strings.ToLower(cmd) + "' command")
}

func syntaxError() resp.Value {
	return resp.Err("ERR syntax error")
}

func validateKey(key string) error {
	if key == "" {
		return errors.New("key must not be empty")
	}
	if len(key) > 512 {
		return errors.New("key must be at most 512 bytes")
	}
	return nil
}

func (s *Server) aofFailure(err error) resp.Value {
	s.failStop(fmt.Errorf("append-only file failure: %w", err))
	return resp.Err("MISCONF Errors writing to the append-only file")
}

// failStop records a terminal AOF failure. The failing command still flushes
// its MISCONF reply; then handleConn closes the listener and ends that
// connection. The owner should call Close, which closes remaining connections.
// Restarting replays the AOF without the failed command.
func (s *Server) failStop(err error) {
	s.fatalMu.Lock()
	if s.fatalErr != nil {
		s.fatalMu.Unlock()
		return
	}
	s.fatalErr = err
	s.fatalMu.Unlock()
	s.logger.Error("fatal_error", "error", err)
}

func (s *Server) stopAccepting() {
	s.listenerMu.Lock()
	listener := s.listener
	s.listenerMu.Unlock()
	if listener != nil {
		_ = listener.Close()
	}
}

func (s *Server) fatalError() error {
	s.fatalMu.Lock()
	defer s.fatalMu.Unlock()
	return s.fatalErr
}

func (s *Server) logSingle(fromAOF bool, args ...string) *resp.Value {
	if fromAOF || s.aof == nil {
		return nil
	}
	if err := s.aof.Append(args); err != nil {
		reply := s.aofFailure(err)
		return &reply
	}
	return nil
}

func (s *Server) append(args ...string) *resp.Value {
	if s.aof == nil {
		return nil
	}
	if err := s.aof.Append(args); err != nil {
		reply := s.aofFailure(err)
		return &reply
	}
	return nil
}

// logSetWithExpiry writes one canonical command for a value and its optional
// absolute expiry, so each mutation is a single AOF record.
func (s *Server) logSetWithExpiry(fromAOF bool, key, value string, expiry int64) *resp.Value {
	if fromAOF {
		return nil
	}
	args := []string{"SET", key, value}
	if expiry != 0 {
		args = append(args, "PXAT", strconv.FormatInt(expiry, 10))
	}
	return s.append(args...)
}

func validKeys(keys []string) *resp.Value {
	for _, key := range keys {
		if err := validateKey(key); err != nil {
			reply := resp.Err("ERR " + err.Error())
			return &reply
		}
	}
	return nil
}

func mul1000(value int64) (int64, bool) {
	if value > math.MaxInt64/1000 || value < math.MinInt64/1000 {
		return 0, false
	}
	return value * 1000, true
}

func addChecked(a, b int64) (int64, bool) {
	if (b > 0 && a > math.MaxInt64-b) || (b < 0 && a < math.MinInt64-b) {
		return 0, false
	}
	return a + b, true
}

// dispatch executes a non-admin command. It must be called with the needed
// server locks held, or during startup replay before any client exists.
func (s *Server) dispatch(cmd string, args []string, fromAOF bool) (resp.Value, bool) {
	switch cmd {
	case "PING":
		if len(args) == 1 {
			return resp.Simple("PONG"), false
		}
		if len(args) == 2 {
			return resp.Bulk(args[1]), false
		}
		return arityError("ping"), false

	case "ECHO":
		if len(args) != 2 {
			return arityError("echo"), false
		}
		return resp.Bulk(args[1]), false

	case "GET":
		if len(args) != 2 {
			return arityError("get"), false
		}
		if err := validateKey(args[1]); err != nil {
			return resp.Err("ERR " + err.Error()), false
		}
		value, ok := s.store.Get(args[1])
		if !ok {
			return resp.NullBulk(), false
		}
		return resp.BulkBytes(value), false

	case "MGET":
		if len(args) < 2 {
			return arityError("mget"), false
		}
		if bad := validKeys(args[1:]); bad != nil {
			return *bad, false
		}
		results := s.store.MGet(args[1:])
		values := make([]resp.Value, len(results))
		for i, result := range results {
			if result.Found {
				values[i] = resp.BulkBytes(result.Value)
			} else {
				values[i] = resp.NullBulk()
			}
		}
		return resp.ArrayVal(values...), false

	case "SET":
		return s.cmdSet(args, fromAOF)

	case "MSET":
		if len(args) < 3 || len(args)%2 == 0 {
			return arityError("mset"), false
		}
		pairs := make([]store.KeyValue, 0, (len(args)-1)/2)
		for i := 1; i < len(args); i += 2 {
			if err := validateKey(args[i]); err != nil {
				return resp.Err("ERR " + err.Error()), false
			}
			pairs = append(pairs, store.KeyValue{Key: args[i], Value: []byte(args[i+1])})
		}
		s.store.MSet(pairs)
		if !fromAOF {
			if failed := s.append(append([]string{"MSET"}, args[1:]...)...); failed != nil {
				return *failed, false
			}
		}
		return resp.Simple("OK"), false

	case "DEL":
		if len(args) < 2 {
			return arityError("del"), false
		}
		if bad := validKeys(args[1:]); bad != nil {
			return *bad, false
		}
		removed := s.store.Del(args[1:])
		if removed > 0 && !fromAOF {
			if failed := s.append(append([]string{"DEL"}, args[1:]...)...); failed != nil {
				return *failed, false
			}
		}
		return resp.Int(int64(removed)), false

	case "EXISTS":
		if len(args) < 2 {
			return arityError("exists"), false
		}
		if bad := validKeys(args[1:]); bad != nil {
			return *bad, false
		}
		return resp.Int(int64(s.store.Exists(args[1:]))), false

	case "INCR", "DECR":
		if len(args) != 2 {
			return arityError(cmd), false
		}
		if err := validateKey(args[1]); err != nil {
			return resp.Err("ERR " + err.Error()), false
		}
		delta := int64(1)
		if cmd == "DECR" {
			delta = -1
		}
		next, expiry, err := s.store.IncrBy(args[1], delta)
		if err != nil {
			if errors.Is(err, store.ErrOverflow) {
				return resp.Err("ERR increment or decrement would overflow"), false
			}
			return resp.Err("ERR value is not an integer or out of range"), false
		}
		if failed := s.logSetWithExpiry(fromAOF, args[1], strconv.FormatInt(next, 10), expiry); failed != nil {
			return *failed, false
		}
		return resp.Int(next), false

	case "EXPIRE", "PEXPIRE", "EXPIREAT", "PEXPIREAT":
		if len(args) != 3 {
			return arityError(cmd), false
		}
		if err := validateKey(args[1]); err != nil {
			return resp.Err("ERR " + err.Error()), false
		}
		value, err := strconv.ParseInt(args[2], 10, 64)
		if err != nil {
			return resp.Err("ERR value is not an integer or out of range"), false
		}
		now := s.store.NowMs()
		var at int64
		valid := true
		switch cmd {
		case "EXPIRE":
			ms, ok := mul1000(value)
			if ok {
				at, ok = addChecked(now, ms)
			}
			valid = ok
		case "PEXPIRE":
			at, valid = addChecked(now, value)
		case "EXPIREAT":
			at, valid = mul1000(value)
		case "PEXPIREAT":
			at = value
		}
		if !valid {
			return resp.Err("ERR invalid expire time in '" + strings.ToLower(cmd) + "' command"), false
		}
		existed, deleted := s.store.ExpireAt(args[1], at)
		if !existed {
			return resp.Int(0), false
		}
		if !fromAOF {
			if deleted {
				if failed := s.append("DEL", args[1]); failed != nil {
					return *failed, false
				}
			} else if failed := s.append("PEXPIREAT", args[1], strconv.FormatInt(at, 10)); failed != nil {
				return *failed, false
			}
		}
		return resp.Int(1), false

	case "TTL", "PTTL":
		if len(args) != 2 {
			return arityError(cmd), false
		}
		if err := validateKey(args[1]); err != nil {
			return resp.Err("ERR " + err.Error()), false
		}
		remaining, exists, hasExpiry := s.store.TTL(args[1])
		if !exists {
			return resp.Int(-2), false
		}
		if !hasExpiry {
			return resp.Int(-1), false
		}
		if cmd == "TTL" {
			return resp.Int((remaining + 500) / 1000), false
		}
		return resp.Int(remaining), false

	case "PERSIST":
		if len(args) != 2 {
			return arityError("persist"), false
		}
		if err := validateKey(args[1]); err != nil {
			return resp.Err("ERR " + err.Error()), false
		}
		if !s.store.Persist(args[1]) {
			return resp.Int(0), false
		}
		if failed := s.logSingle(fromAOF, "PERSIST", args[1]); failed != nil {
			return *failed, false
		}
		return resp.Int(1), false

	case "TYPE":
		if len(args) != 2 {
			return arityError("type"), false
		}
		if err := validateKey(args[1]); err != nil {
			return resp.Err("ERR " + err.Error()), false
		}
		if _, ok := s.store.Get(args[1]); ok {
			return resp.Simple("string"), false
		}
		return resp.Simple("none"), false

	case "KEYS":
		if len(args) != 2 {
			return arityError("keys"), false
		}
		keys, err := s.store.Keys(args[1])
		if err != nil {
			return resp.Err("ERR invalid pattern"), false
		}
		values := make([]resp.Value, len(keys))
		for i, key := range keys {
			values[i] = resp.Bulk(key)
		}
		return resp.ArrayVal(values...), false

	case "SCAN":
		return s.cmdScan(args)

	case "DBSIZE":
		if len(args) != 1 {
			return arityError("dbsize"), false
		}
		return resp.Int(int64(s.store.DBSize())), false

	case "FLUSHDB":
		if len(args) != 1 {
			return arityError("flushdb"), false
		}
		s.store.Flush()
		if failed := s.logSingle(fromAOF, "FLUSHDB"); failed != nil {
			return *failed, false
		}
		return resp.Simple("OK"), false

	case "INFO":
		if len(args) > 2 {
			return arityError("info"), false
		}
		return resp.Bulk(s.infoText()), false

	case "SAVE", "REWRITEAOF":
		return resp.Err("ERR command cannot run during startup replay"), false

	default:
		name := strings.ToLower(cmd)
		if len(name) > 64 {
			name = name[:64]
		}
		return resp.Err(fmt.Sprintf("ERR unknown command '%s'", name)), false
	}
}

func (s *Server) cmdSet(args []string, fromAOF bool) (resp.Value, bool) {
	if len(args) < 3 {
		return arityError("set"), false
	}
	key, value := args[1], args[2]
	if err := validateKey(key); err != nil {
		return resp.Err("ERR " + err.Error()), false
	}

	var opts store.SetOptions
	expirySet := false
	for i := 3; i < len(args); i++ {
		option := strings.ToUpper(args[i])
		switch option {
		case "NX":
			if opts.NX || opts.XX {
				return syntaxError(), false
			}
			opts.NX = true
		case "XX":
			if opts.NX || opts.XX {
				return syntaxError(), false
			}
			opts.XX = true
		case "KEEPTTL":
			if opts.KeepTTL || expirySet {
				return syntaxError(), false
			}
			opts.KeepTTL = true
		case "GET":
			if opts.GetOld {
				return syntaxError(), false
			}
			opts.GetOld = true
		case "EX", "PX", "EXAT", "PXAT":
			if expirySet || opts.KeepTTL || i+1 >= len(args) {
				return syntaxError(), false
			}
			number, err := strconv.ParseInt(args[i+1], 10, 64)
			if err != nil || number <= 0 {
				return resp.Err("ERR invalid expire time in 'set' command"), false
			}
			now := s.store.NowMs()
			var at int64
			valid := true
			switch option {
			case "EX":
				var ms int64
				if ms, valid = mul1000(number); valid {
					at, valid = addChecked(now, ms)
				}
			case "PX":
				at, valid = addChecked(now, number)
			case "EXAT":
				at, valid = mul1000(number)
			case "PXAT":
				at = number
			}
			if !valid {
				return resp.Err("ERR invalid expire time in 'set' command"), false
			}
			opts.ExpiresAt = at
			expirySet = true
			i++
		default:
			return syntaxError(), false
		}
	}

	set, old, hadOld, effectiveExpiry := s.store.Set(key, []byte(value), opts)
	if set {
		if failed := s.logSetWithExpiry(fromAOF, key, value, effectiveExpiry); failed != nil {
			return *failed, false
		}
	}
	if opts.GetOld {
		if hadOld {
			return resp.BulkBytes(old), false
		}
		return resp.NullBulk(), false
	}
	if !set {
		return resp.NullBulk(), false
	}
	return resp.Simple("OK"), false
}

func (s *Server) cmdScan(args []string) (resp.Value, bool) {
	if len(args) < 2 {
		return arityError("scan"), false
	}
	cursor := args[1]
	pattern := "*"
	count := 10
	for i := 2; i < len(args); i++ {
		switch strings.ToUpper(args[i]) {
		case "MATCH":
			if i+1 >= len(args) {
				return syntaxError(), false
			}
			pattern = args[i+1]
			i++
		case "COUNT":
			if i+1 >= len(args) {
				return syntaxError(), false
			}
			n, parseErr := strconv.Atoi(args[i+1])
			if parseErr != nil || n <= 0 {
				return resp.Err("ERR COUNT must be a positive integer"), false
			}
			count = n
			i++
		default:
			return syntaxError(), false
		}
	}
	next, keys, err := s.store.Scan(cursor, pattern, count)
	if err != nil {
		if errors.Is(err, store.ErrInvalidCursor) {
			return resp.Err("ERR invalid cursor"), false
		}
		return resp.Err("ERR invalid pattern"), false
	}
	values := make([]resp.Value, len(keys))
	for i, key := range keys {
		values[i] = resp.Bulk(key)
	}
	return resp.ArrayVal(resp.Bulk(next), resp.ArrayVal(values...)), false
}

func (s *Server) infoText() string {
	keys, expiring := s.store.Stats()
	aofEnabled := 0
	if s.aof != nil {
		aofEnabled = 1
	}
	var b strings.Builder
	fmt.Fprintf(&b, "# Server\n")
	fmt.Fprintf(&b, "pocketkv_version:%s\n", Version)
	fmt.Fprintf(&b, "go_version:%s\n", runtime.Version())
	fmt.Fprintf(&b, "uptime_seconds:%d\n", int64(time.Since(s.startTime).Seconds()))
	fmt.Fprintf(&b, "# Clients\n")
	fmt.Fprintf(&b, "connected_clients:%d\n", s.connectedClients())
	fmt.Fprintf(&b, "total_connections_received:%d\n", s.totalConns.Load())
	fmt.Fprintf(&b, "# Stats\n")
	fmt.Fprintf(&b, "total_commands_processed:%d\n", s.totalCommands.Load())
	fmt.Fprintf(&b, "# Persistence\n")
	fmt.Fprintf(&b, "aof_enabled:%d\n", aofEnabled)
	fmt.Fprintf(&b, "aof_fsync:%s\n", s.opts.AppendFsync)
	fmt.Fprintf(&b, "last_save_unix:%d\n", s.lastSaveUnix.Load())
	fmt.Fprintf(&b, "last_aof_rewrite_unix:%d\n", s.lastRewrite.Load())
	fmt.Fprintf(&b, "# Keyspace\n")
	if keys > 0 {
		fmt.Fprintf(&b, "db0:keys=%d,expires=%d\n", keys, expiring)
	} else {
		fmt.Fprintf(&b, "db0:keys=0,expires=0\n")
	}
	return b.String()
}
