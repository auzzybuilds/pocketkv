// Package store is the in-memory key-value engine behind PocketKV. Keys are
// split across 64 shards. Each shard has its own mutex; multi-key commands lock
// the involved shards in sorted order to avoid deadlocks.
package store

import (
	"encoding/base64"
	"errors"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const numShards = 64

const scanCursorPrefix = "k:"

var (
	ErrInvalidPattern = errors.New("invalid pattern")
	ErrInvalidCursor  = errors.New("invalid cursor")
	ErrNotInteger     = errors.New("value is not an integer or out of range")
	ErrOverflow       = errors.New("increment or decrement would overflow")
)

type entry struct {
	value     []byte
	expiresAt int64 // Unix milliseconds; 0 means no expiry.
}

type shard struct {
	mu    sync.RWMutex
	items map[string]entry
}

// Store is a sharded string key-value store with per-key expiration.
type Store struct {
	shards [numShards]shard
	now    func() int64
}

// SetOptions controls one SET operation.
type SetOptions struct {
	NX, XX, KeepTTL, GetOld bool
	ExpiresAt               int64
}

type GetResult struct {
	Value []byte
	Found bool
}

type KeyValue struct {
	Key   string
	Value []byte
}

// Entry is a copied key/value pair used by snapshots and AOF rewrites.
type Entry struct {
	Key       string
	Value     []byte
	ExpiresAt int64
}

func New() *Store {
	s := &Store{now: func() int64 { return time.Now().UnixMilli() }}
	for i := range s.shards {
		s.shards[i].items = make(map[string]entry)
	}
	return s
}

func (s *Store) NowMs() int64 { return s.now() }

func shardIndex(key string) int {
	// FNV-1a, inlined to avoid an allocation on every lookup.
	h := uint32(2166136261)
	for i := 0; i < len(key); i++ {
		h ^= uint32(key[i])
		h *= 16777619
	}
	return int(h & (numShards - 1))
}

func isExpired(e entry, nowMs int64) bool {
	return e.expiresAt != 0 && e.expiresAt <= nowMs
}

func copyBytes(b []byte) []byte {
	if len(b) == 0 {
		return nil
	}
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

func uniqueShards(keys []string) []int {
	seen := make(map[int]struct{}, len(keys))
	indices := make([]int, 0, len(keys))
	for _, key := range keys {
		idx := shardIndex(key)
		if _, ok := seen[idx]; !ok {
			seen[idx] = struct{}{}
			indices = append(indices, idx)
		}
	}
	sort.Ints(indices)
	return indices
}

func (s *Store) lockShards(keys []string, write bool) func() {
	indices := uniqueShards(keys)
	for _, idx := range indices {
		if write {
			s.shards[idx].mu.Lock()
		} else {
			s.shards[idx].mu.RLock()
		}
	}
	return func() {
		for i := len(indices) - 1; i >= 0; i-- {
			if write {
				s.shards[indices[i]].mu.Unlock()
			} else {
				s.shards[indices[i]].mu.RUnlock()
			}
		}
	}
}

func (s *Store) Get(key string) ([]byte, bool) {
	now := s.NowMs()
	sh := &s.shards[shardIndex(key)]

	sh.mu.RLock()
	e, ok := sh.items[key]
	if !ok {
		sh.mu.RUnlock()
		return nil, false
	}
	if !isExpired(e, now) {
		sh.mu.RUnlock()
		return e.value, true
	}
	sh.mu.RUnlock()

	sh.mu.Lock()
	e, ok = sh.items[key]
	if ok && isExpired(e, now) {
		delete(sh.items, key)
		ok = false
	}
	sh.mu.Unlock()
	if !ok {
		return nil, false
	}
	return e.value, true
}

// Set applies SET semantics atomically for one key.
func (s *Store) Set(key string, value []byte, opts SetOptions) (set bool, old []byte, hadOld bool, effectiveExpiresAt int64) {
	now := s.NowMs()
	sh := &s.shards[shardIndex(key)]
	sh.mu.Lock()
	defer sh.mu.Unlock()

	e, ok := sh.items[key]
	if ok && isExpired(e, now) {
		delete(sh.items, key)
		ok = false
	}
	if ok {
		old = e.value
		hadOld = true
	}
	if (opts.NX && ok) || (opts.XX && !ok) {
		return false, old, hadOld, 0
	}
	expiry := opts.ExpiresAt
	if opts.KeepTTL && ok {
		expiry = e.expiresAt
	}
	sh.items[key] = entry{value: copyBytes(value), expiresAt: expiry}
	return true, old, hadOld, expiry
}

func (s *Store) MGet(keys []string) []GetResult {
	now := s.NowMs()
	unlock := s.lockShards(keys, false)
	defer unlock()

	results := make([]GetResult, len(keys))
	for i, key := range keys {
		e, ok := s.shards[shardIndex(key)].items[key]
		if ok && !isExpired(e, now) {
			results[i] = GetResult{Value: e.value, Found: true}
		}
	}
	return results
}

func (s *Store) MSet(pairs []KeyValue) {
	keys := make([]string, len(pairs))
	for i, pair := range pairs {
		keys[i] = pair.Key
	}
	unlock := s.lockShards(keys, true)
	defer unlock()

	for _, pair := range pairs {
		s.shards[shardIndex(pair.Key)].items[pair.Key] = entry{value: copyBytes(pair.Value)}
	}
}

func (s *Store) Del(keys []string) int {
	now := s.NowMs()
	unlock := s.lockShards(keys, true)
	defer unlock()

	removed := 0
	for _, key := range keys {
		sh := &s.shards[shardIndex(key)]
		e, ok := sh.items[key]
		if !ok {
			continue
		}
		delete(sh.items, key)
		if !isExpired(e, now) {
			removed++
		}
	}
	return removed
}

func (s *Store) Exists(keys []string) int {
	now := s.NowMs()
	unlock := s.lockShards(keys, false)
	defer unlock()

	found := 0
	for _, key := range keys {
		e, ok := s.shards[shardIndex(key)].items[key]
		if ok && !isExpired(e, now) {
			found++
		}
	}
	return found
}

// IncrBy adds delta to an integer value. A live key keeps its existing TTL.
func (s *Store) IncrBy(key string, delta int64) (newValue int64, expiresAt int64, err error) {
	now := s.NowMs()
	sh := &s.shards[shardIndex(key)]
	sh.mu.Lock()
	defer sh.mu.Unlock()

	e, ok := sh.items[key]
	if ok && isExpired(e, now) {
		delete(sh.items, key)
		ok = false
	}
	var current int64
	if ok {
		text := string(e.value)
		parsed, parseErr := strconv.ParseInt(text, 10, 64)
		if parseErr != nil || strconv.FormatInt(parsed, 10) != text {
			return 0, 0, ErrNotInteger
		}
		current = parsed
	}
	if (delta > 0 && current > math.MaxInt64-delta) || (delta < 0 && current < math.MinInt64-delta) {
		return 0, 0, ErrOverflow
	}
	next := current + delta
	ttl := int64(0)
	if ok {
		ttl = e.expiresAt
	}
	sh.items[key] = entry{value: []byte(strconv.FormatInt(next, 10)), expiresAt: ttl}
	return next, ttl, nil
}

// ExpireAt sets an absolute expiry. A time at or before now deletes the key.
func (s *Store) ExpireAt(key string, atMs int64) (existed bool, deleted bool) {
	now := s.NowMs()
	sh := &s.shards[shardIndex(key)]
	sh.mu.Lock()
	defer sh.mu.Unlock()

	e, ok := sh.items[key]
	if !ok {
		return false, false
	}
	if isExpired(e, now) {
		delete(sh.items, key)
		return false, false
	}
	if atMs <= now {
		delete(sh.items, key)
		return true, true
	}
	e.expiresAt = atMs
	sh.items[key] = e
	return true, false
}

func (s *Store) Persist(key string) bool {
	now := s.NowMs()
	sh := &s.shards[shardIndex(key)]
	sh.mu.Lock()
	defer sh.mu.Unlock()

	e, ok := sh.items[key]
	if !ok {
		return false
	}
	if isExpired(e, now) {
		delete(sh.items, key)
		return false
	}
	if e.expiresAt == 0 {
		return false
	}
	e.expiresAt = 0
	sh.items[key] = e
	return true
}

func (s *Store) TTL(key string) (remainingMs int64, exists bool, hasExpiry bool) {
	now := s.NowMs()
	sh := &s.shards[shardIndex(key)]
	sh.mu.Lock()
	defer sh.mu.Unlock()

	e, ok := sh.items[key]
	if !ok {
		return 0, false, false
	}
	if isExpired(e, now) {
		delete(sh.items, key)
		return 0, false, false
	}
	if e.expiresAt == 0 {
		return 0, true, false
	}
	return e.expiresAt - now, true, true
}

func (s *Store) SweepExpired() int {
	now := s.NowMs()
	removed := 0
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.Lock()
		for key, e := range sh.items {
			if isExpired(e, now) {
				delete(sh.items, key)
				removed++
			}
		}
		sh.mu.Unlock()
	}
	return removed
}

func (s *Store) Flush() {
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.Lock()
		sh.items = make(map[string]entry)
		sh.mu.Unlock()
	}
}

func (s *Store) DBSize() int {
	now := s.NowMs()
	count := 0
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.RLock()
		for _, e := range sh.items {
			if !isExpired(e, now) {
				count++
			}
		}
		sh.mu.RUnlock()
	}
	return count
}

// Stats returns live key count and how many live keys have an expiry.
func (s *Store) Stats() (keys int, expiring int) {
	now := s.NowMs()
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.RLock()
		for _, e := range sh.items {
			if isExpired(e, now) {
				continue
			}
			keys++
			if e.expiresAt != 0 {
				expiring++
			}
		}
		sh.mu.RUnlock()
	}
	return keys, expiring
}

// SnapshotEntries returns copies of all live entries, sorted by key.
func (s *Store) SnapshotEntries() []Entry {
	now := s.NowMs()
	entries := make([]Entry, 0, s.DBSize())
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.RLock()
		for key, e := range sh.items {
			if isExpired(e, now) {
				continue
			}
			entries = append(entries, Entry{
				Key:       key,
				Value:     copyBytes(e.value),
				ExpiresAt: e.expiresAt,
			})
		}
		sh.mu.RUnlock()
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Key < entries[j].Key })
	return entries
}

// Restore inserts an entry without checking Redis command semantics. It is
// used when loading a snapshot. Expired entries are ignored and report false.
func (s *Store) Restore(key string, value []byte, expiresAt int64) bool {
	if expiresAt != 0 && expiresAt <= s.NowMs() {
		return false
	}
	sh := &s.shards[shardIndex(key)]
	sh.mu.Lock()
	sh.items[key] = entry{value: copyBytes(value), expiresAt: expiresAt}
	sh.mu.Unlock()
	return true
}

func (s *Store) Keys(pattern string) ([]string, error) {
	re, err := compileGlob(pattern)
	if err != nil {
		return nil, err
	}
	now := s.NowMs()
	keys := make([]string, 0)
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.Lock()
		for key, e := range sh.items {
			if isExpired(e, now) {
				delete(sh.items, key)
				continue
			}
			if re.MatchString(key) {
				keys = append(keys, key)
			}
		}
		sh.mu.Unlock()
	}
	sort.Strings(keys)
	return keys, nil
}

// Scan returns up to count live keys matching pattern whose names sort after
// the opaque cursor. Cursor "" or "0" starts from the beginning; any other
// cursor must be one returned by an earlier Scan call. Each call collects and
// sorts all matching keys, so it is O(N) in the number of live keys.
func (s *Store) Scan(cursor string, pattern string, count int) (next string, keys []string, err error) {
	re, err := compileGlob(pattern)
	if err != nil {
		return "", nil, err
	}
	if count <= 0 {
		count = 10
	}
	afterKey := ""
	hasCursor := false
	if cursor != "" && cursor != "0" {
		if !strings.HasPrefix(cursor, scanCursorPrefix) {
			return "", nil, ErrInvalidCursor
		}
		decoded, decodeErr := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(cursor, scanCursorPrefix))
		if decodeErr != nil {
			return "", nil, ErrInvalidCursor
		}
		afterKey = string(decoded)
		hasCursor = true
	}

	now := s.NowMs()
	all := make([]string, 0)
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.RLock()
		for key, e := range sh.items {
			if !isExpired(e, now) && re.MatchString(key) {
				if hasCursor && key <= afterKey {
					continue
				}
				all = append(all, key)
			}
		}
		sh.mu.RUnlock()
	}
	sort.Strings(all)

	end := count
	if end > len(all) {
		end = len(all)
	}
	if end == 0 {
		return "0", []string{}, nil
	}
	if end < len(all) {
		next = scanCursorPrefix + base64.RawURLEncoding.EncodeToString([]byte(all[end-1]))
	} else {
		next = "0"
	}
	return next, all[:end], nil
}

func compileGlob(pattern string) (*regexp.Regexp, error) {
	if len(pattern) > 1024 {
		return nil, ErrInvalidPattern
	}
	var b strings.Builder
	b.WriteString("(?s)^")
	for i := 0; i < len(pattern); i++ {
		c := pattern[i]
		switch c {
		case '*':
			b.WriteString(".*")
		case '?':
			b.WriteString(".")
		case '\\':
			i++
			if i >= len(pattern) {
				return nil, ErrInvalidPattern
			}
			b.WriteString(regexp.QuoteMeta(string(pattern[i])))
		case '[':
			j := i + 1
			if j < len(pattern) && (pattern[j] == '^' || pattern[j] == '!') {
				j++
			}
			if j < len(pattern) && pattern[j] == ']' {
				j++
			}
			for j < len(pattern) {
				if pattern[j] == '\\' && j+1 < len(pattern) {
					j += 2
					continue
				}
				if pattern[j] == ']' {
					break
				}
				j++
			}
			if j >= len(pattern) {
				return nil, ErrInvalidPattern
			}
			class := pattern[i+1 : j]
			negated := false
			if len(class) > 0 && (class[0] == '^' || class[0] == '!') {
				negated = true
				class = class[1:]
			}
			if len(class) == 0 {
				return nil, ErrInvalidPattern
			}
			b.WriteByte('[')
			if negated {
				b.WriteByte('^')
			}
			for k := 0; k < len(class); k++ {
				ch := class[k]
				if ch == '\\' && k+1 < len(class) {
					k++
					b.WriteString(regexp.QuoteMeta(string(class[k])))
					continue
				}
				if ch == '\\' || ch == ']' || (ch == '^' && k == 0) {
					b.WriteByte('\\')
				}
				b.WriteByte(ch)
			}
			b.WriteByte(']')
			i = j
		default:
			b.WriteString(regexp.QuoteMeta(string(c)))
		}
	}
	b.WriteString("$")
	re, err := regexp.Compile(b.String())
	if err != nil {
		return nil, ErrInvalidPattern
	}
	return re, nil
}
