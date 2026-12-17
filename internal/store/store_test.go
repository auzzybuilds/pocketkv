package store

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"sync"
	"testing"
)

func newTestStore(start int64) (*Store, *int64) {
	s := New()
	now := start
	s.now = func() int64 { return now }
	return s, &now
}

func TestSetGetDelete(t *testing.T) {
	s := New()
	if _, ok := s.Get("missing"); ok {
		t.Fatal("missing key found")
	}
	set, old, hadOld, expiry := s.Set("key", []byte("value"), SetOptions{})
	if !set || hadOld || old != nil || expiry != 0 {
		t.Fatalf("first Set = %v %q %v %d", set, old, hadOld, expiry)
	}
	value, ok := s.Get("key")
	if !ok || string(value) != "value" {
		t.Fatalf("Get = %q, %v", value, ok)
	}
	// The stored value must be a copy.
	input := []byte("abc")
	s.Set("copy", input, SetOptions{})
	input[0] = 'z'
	if got, _ := s.Get("copy"); string(got) != "abc" {
		t.Fatalf("stored value aliases caller buffer: %q", got)
	}

	if n := s.Del([]string{"key", "key", "missing"}); n != 1 {
		t.Fatalf("Del = %d, want 1", n)
	}
	if _, ok := s.Get("key"); ok {
		t.Fatal("deleted key still present")
	}
	if n := s.DBSize(); n != 1 {
		t.Fatalf("DBSize = %d, want 1", n)
	}
}

func TestSetNXAndXX(t *testing.T) {
	s := New()
	if set, _, _, _ := s.Set("k", []byte("one"), SetOptions{XX: true}); set {
		t.Fatal("XX set a missing key")
	}
	if set, _, _, _ := s.Set("k", []byte("one"), SetOptions{NX: true}); !set {
		t.Fatal("NX failed on missing key")
	}
	if set, old, hadOld, _ := s.Set("k", []byte("two"), SetOptions{NX: true}); set || !hadOld || string(old) != "one" {
		t.Fatalf("NX overwrote existing: %v %q %v", set, old, hadOld)
	}
	if got, _ := s.Get("k"); string(got) != "one" {
		t.Fatalf("value changed to %q", got)
	}
	if set, old, hadOld, _ := s.Set("k", []byte("two"), SetOptions{XX: true, GetOld: true}); !set || !hadOld || string(old) != "one" {
		t.Fatalf("XX failed: %v %q %v", set, old, hadOld)
	}
	if got, _ := s.Get("k"); string(got) != "two" {
		t.Fatalf("value = %q, want two", got)
	}
}

func TestSetKeepTTLAndGetOld(t *testing.T) {
	s, now := newTestStore(1_000_000)
	s.Set("k", []byte("v1"), SetOptions{ExpiresAt: *now + 5000})
	s.Set("k", []byte("v2"), SetOptions{KeepTTL: true})
	remaining, exists, hasExpiry := s.TTL("k")
	if !exists || !hasExpiry || remaining != 5000 {
		t.Fatalf("TTL after KEEPTTL = %d %v %v", remaining, exists, hasExpiry)
	}
	set, old, hadOld, expiry := s.Set("k", []byte("v3"), SetOptions{XX: true, GetOld: true})
	if !set || !hadOld || string(old) != "v2" || expiry != 0 {
		t.Fatalf("SET XX GET = %v %q %v %d", set, old, hadOld, expiry)
	}
	if remaining, _, hasExpiry := s.TTL("k"); hasExpiry || remaining != 0 {
		t.Fatalf("plain SET should clear TTL, got remaining=%d hasExpiry=%v", remaining, hasExpiry)
	}
}

func TestExpiryLifecycle(t *testing.T) {
	s, now := newTestStore(1_000_000)
	s.Set("a", []byte("1"), SetOptions{})
	s.Set("b", []byte("2"), SetOptions{ExpiresAt: *now + 1000})
	s.Set("c", []byte("3"), SetOptions{ExpiresAt: *now + 10})

	*now += 20
	keys, expiring := s.Stats()
	if keys != 2 || expiring != 1 {
		t.Fatalf("Stats after c expires = %d keys, %d expiring", keys, expiring)
	}
	if got, ok := s.Get("c"); ok {
		t.Fatalf("expired key returned %q", got)
	}
	if remaining, exists, hasExpiry := s.TTL("b"); !exists || !hasExpiry || remaining != 980 {
		t.Fatalf("TTL(b) = %d %v %v", remaining, exists, hasExpiry)
	}
	if removed := s.SweepExpired(); removed != 0 {
		t.Fatalf("SweepExpired = %d, want 0 (c already removed by Get)", removed)
	}

	*now += 2000
	if removed := s.SweepExpired(); removed != 1 {
		t.Fatalf("SweepExpired = %d, want 1", removed)
	}
	if _, ok := s.Get("b"); ok {
		t.Fatal("b survived past expiry")
	}
	if remaining, exists, _ := s.TTL("b"); exists || remaining != 0 {
		t.Fatal("TTL on expired key should report missing")
	}
}

func TestExpirePersistAndImmediateDelete(t *testing.T) {
	s, now := newTestStore(1_000_000)
	if existed, deleted := s.ExpireAt("missing", *now+100); existed || deleted {
		t.Fatal("ExpireAt on missing key")
	}
	s.Set("k", []byte("v"), SetOptions{})
	if existed, deleted := s.ExpireAt("k", *now+5000); !existed || deleted {
		t.Fatalf("ExpireAt = %v %v", existed, deleted)
	}
	if expired := s.Persist("k"); !expired {
		t.Fatal("Persist returned false")
	}
	if expired := s.Persist("k"); expired {
		t.Fatal("second Persist should return false")
	}
	if _, exists, hasExpiry := s.TTL("k"); !exists || hasExpiry {
		t.Fatal("key should exist without expiry")
	}
	if existed, deleted := s.ExpireAt("k", *now); !existed || !deleted {
		t.Fatalf("ExpireAt(now) = %v %v", existed, deleted)
	}
	if _, ok := s.Get("k"); ok {
		t.Fatal("key expired at now is still present")
	}
}

func TestIncrDecr(t *testing.T) {
	s, _ := newTestStore(1_000_000)
	if n, _, err := s.IncrBy("counter", 1); err != nil || n != 1 {
		t.Fatalf("INCR new = %d, %v", n, err)
	}
	if n, _, err := s.IncrBy("counter", 1); err != nil || n != 2 {
		t.Fatalf("INCR = %d, %v", n, err)
	}
	if n, _, err := s.IncrBy("counter", -5); err != nil || n != -3 {
		t.Fatalf("DECR = %d, %v", n, err)
	}
	s.Set("alpha", []byte("abc"), SetOptions{})
	if _, _, err := s.IncrBy("alpha", 1); !errors.Is(err, ErrNotInteger) {
		t.Fatalf("IncrBy non-integer err = %v", err)
	}
	s.Set("leading-zero", []byte("01"), SetOptions{})
	if _, _, err := s.IncrBy("leading-zero", 1); !errors.Is(err, ErrNotInteger) {
		t.Fatalf("IncrBy 01 err = %v", err)
	}
	s.Set("max", []byte(strconv.FormatInt(math.MaxInt64, 10)), SetOptions{})
	if _, _, err := s.IncrBy("max", 1); !errors.Is(err, ErrOverflow) {
		t.Fatalf("IncrBy overflow err = %v", err)
	}
	s.Set("min", []byte(strconv.FormatInt(math.MinInt64, 10)), SetOptions{})
	if _, _, err := s.IncrBy("min", -1); !errors.Is(err, ErrOverflow) {
		t.Fatalf("IncrBy underflow err = %v", err)
	}
	s.Set("ttl-counter", []byte("10"), SetOptions{ExpiresAt: s.NowMs() + 3000})
	n, expiry, err := s.IncrBy("ttl-counter", 5)
	if err != nil || n != 15 || expiry != s.NowMs()+3000 {
		t.Fatalf("IncrBy with TTL = %d %d %v", n, expiry, err)
	}
}

func TestMultiKeyCommands(t *testing.T) {
	s := New()
	pairs := make([]KeyValue, 200)
	for i := range pairs {
		pairs[i] = KeyValue{Key: fmt.Sprintf("k:%d", i), Value: []byte(fmt.Sprintf("v:%d", i))}
	}
	s.MSet(pairs)
	keys := []string{"k:0", "k:199", "missing", "k:0", "k:50"}
	if got := s.Exists(keys); got != 4 {
		t.Fatalf("Exists = %d, want 4", got)
	}
	results := s.MGet(keys)
	if !results[0].Found || string(results[0].Value) != "v:0" || results[2].Found || !results[3].Found || string(results[4].Value) != "v:50" {
		t.Fatalf("MGet results = %#v", results)
	}
	if removed := s.Del([]string{"k:0", "k:1", "k:0", "missing"}); removed != 2 {
		t.Fatalf("Del = %d, want 2", removed)
	}
	if got := s.DBSize(); got != 198 {
		t.Fatalf("DBSize = %d, want 198", got)
	}
}

func TestKeysAndScanGlob(t *testing.T) {
	s := New()
	keys := []string{"user:1", "user:2", "user:10", "user:abc", "order:1", "a*b", "axb", "a?b", "a]b", "a[b", `a\b`, "a\nb"}
	for _, key := range keys {
		s.Set(key, []byte("v"), SetOptions{})
	}

	cases := []struct {
		pattern string
		want    []string
	}{
		{"user:*", []string{"user:1", "user:10", "user:2", "user:abc"}},
		{"user:?", []string{"user:1", "user:2"}},
		{"user:[0-9]", []string{"user:1", "user:2"}},
		{"user:[0-9][0-9]", []string{"user:10"}},
		{"user:[!0-9]*", []string{"user:abc"}},
		{`user:[a-c]bc`, []string{"user:abc"}},
		{`a\*b`, []string{"a*b"}},
		{"a?b", []string{"a\nb", "a*b", "a?b", "a[b", `a\b`, "a]b", "axb"}},
		{"a[?]b", []string{"a?b"}},
		{"a[]]b", []string{"a]b"}},
		{`a[\\]b`, []string{`a\b`}},
		{"nomatch*", []string{}},
	}
	for _, tc := range cases {
		got, err := s.Keys(tc.pattern)
		if err != nil {
			t.Errorf("Keys(%q) error: %v", tc.pattern, err)
			continue
		}
		if len(got) != len(tc.want) {
			t.Errorf("Keys(%q) = %v, want %v", tc.pattern, got, tc.want)
			continue
		}
		for i := range got {
			if got[i] != tc.want[i] {
				t.Errorf("Keys(%q)[%d] = %q, want %q", tc.pattern, i, got[i], tc.want[i])
			}
		}
	}

	for _, bad := range []string{"[abc", `abc\`, "[]", "[!]", "[z-a]"} {
		if _, err := s.Keys(bad); !errors.Is(err, ErrInvalidPattern) {
			t.Errorf("Keys(%q) err = %v, want ErrInvalidPattern", bad, err)
		}
	}
}

func TestScanPagination(t *testing.T) {
	s := New()
	for i := 0; i < 25; i++ {
		s.Set(fmt.Sprintf("scan:%02d", i), []byte("v"), SetOptions{})
	}
	for i := 0; i < 5; i++ {
		s.Set(fmt.Sprintf("other:%d", i), []byte("v"), SetOptions{})
	}
	var collected []string
	cursor := "0"
	pages := 0
	for {
		next, batch, err := s.Scan(cursor, "scan:*", 10)
		if err != nil {
			t.Fatalf("Scan: %v", err)
		}
		collected = append(collected, batch...)
		pages++
		if next == "0" {
			break
		}
		cursor = next
		if pages > 10 {
			t.Fatal("scan did not terminate")
		}
	}
	if pages != 3 || len(collected) != 25 {
		t.Fatalf("pages=%d, keys=%d, want 3 and 25", pages, len(collected))
	}
	for i := 0; i < 25; i++ {
		want := fmt.Sprintf("scan:%02d", i)
		if collected[i] != want {
			t.Fatalf("collected[%d] = %q, want %q", i, collected[i], want)
		}
	}
	if _, _, err := s.Scan("0", "[bad", 10); !errors.Is(err, ErrInvalidPattern) {
		t.Fatalf("Scan bad pattern err = %v", err)
	}
	if next, keys, err := s.Scan("0", "*", 0); err != nil || next == "0" || len(keys) == 0 {
		t.Fatalf("Scan default count = %q %d %v", next, len(keys), err)
	}
	for _, bad := range []string{"abc", "k:!!!", "1"} {
		if _, _, err := s.Scan(bad, "*", 10); !errors.Is(err, ErrInvalidCursor) {
			t.Fatalf("Scan cursor %q err = %v, want ErrInvalidCursor", bad, err)
		}
	}
}

func TestScanCursorIsStableAcrossMutations(t *testing.T) {
	s := New()
	for _, key := range []string{"a", "b", "c", "d", "e"} {
		s.Set(key, []byte("v"), SetOptions{})
	}
	next, keys, err := s.Scan("0", "*", 2)
	if err != nil || len(keys) != 2 || keys[0] != "a" || keys[1] != "b" || next == "0" {
		t.Fatalf("first page = %q %v %v", next, keys, err)
	}
	// Mutating keys before the cursor must not shift the next page.
	s.Del([]string{"a"})
	s.Set("0", []byte("v"), SetOptions{})
	next2, keys, err := s.Scan(next, "*", 2)
	if err != nil || len(keys) != 2 || keys[0] != "c" || keys[1] != "d" || next2 == "0" {
		t.Fatalf("second page = %q %v %v", next2, keys, err)
	}
	s.Del([]string{"c"})
	s.Set("f", []byte("v"), SetOptions{})
	lastCursor, keys, err := s.Scan(next2, "*", 2)
	if err != nil || len(keys) != 2 || keys[0] != "e" || keys[1] != "f" || lastCursor != "0" {
		t.Fatalf("third page = %q %v %v", lastCursor, keys, err)
	}
}

func TestSnapshotEntriesAndRestore(t *testing.T) {
	s, now := newTestStore(1_000_000)
	s.Set("b", []byte("2"), SetOptions{ExpiresAt: *now + 1000})
	s.Set("a", []byte("1"), SetOptions{})
	s.Set("expired", []byte("x"), SetOptions{ExpiresAt: *now - 1})
	entries := s.SnapshotEntries()
	if len(entries) != 2 || entries[0].Key != "a" || entries[1].Key != "b" || entries[1].ExpiresAt != *now+1000 {
		t.Fatalf("SnapshotEntries = %#v", entries)
	}
	restored, _ := newTestStore(*now)
	for _, entry := range entries {
		restored.Restore(entry.Key, entry.Value, entry.ExpiresAt)
	}
	restored.Restore("stale", []byte("x"), *now)
	if got := restored.DBSize(); got != 2 {
		t.Fatalf("restored size = %d, want 2", got)
	}
	if v, ok := restored.Get("b"); !ok || string(v) != "2" {
		t.Fatalf("restored b = %q %v", v, ok)
	}
	if remaining, exists, hasExpiry := restored.TTL("b"); !exists || !hasExpiry || remaining != 1000 {
		t.Fatalf("restored TTL = %d %v %v", remaining, exists, hasExpiry)
	}
}

func TestFlush(t *testing.T) {
	s := New()
	s.Set("a", []byte("1"), SetOptions{})
	s.Set("b", []byte("2"), SetOptions{})
	s.Flush()
	if s.DBSize() != 0 {
		t.Fatalf("DBSize after Flush = %d", s.DBSize())
	}
	if _, ok := s.Get("a"); ok {
		t.Fatal("key survived Flush")
	}
}

func TestConcurrentAccess(t *testing.T) {
	s := New()
	const goroutines = 16
	const iterations = 300
	var wg sync.WaitGroup
	errCh := make(chan error, goroutines*4)
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				key := fmt.Sprintf("g:%d:%d", id, i)
				s.Set(key, []byte(strconv.Itoa(i)), SetOptions{})
				if value, ok := s.Get(key); !ok || string(value) != strconv.Itoa(i) {
					select {
					case errCh <- fmt.Errorf("goroutine %d: bad get %q %v", id, value, ok):
					default:
					}
					return
				}
				if i%3 == 0 {
					s.Del([]string{key})
				}
				if _, _, err := s.IncrBy("counter", 1); err != nil {
					select {
					case errCh <- fmt.Errorf("goroutine %d: incr: %w", id, err):
					default:
					}
					return
				}
				if i%25 == 0 {
					_, _ = s.Keys("g:*")
					s.SweepExpired()
					s.SnapshotEntries()
					s.DBSize()
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Error(err)
	}
	value, ok := s.Get("counter")
	want := goroutines * iterations
	if !ok || string(value) != strconv.Itoa(want) {
		t.Fatalf("counter = %q, %v, want %d", value, ok, want)
	}
	remaining := goroutines * (iterations - (iterations+2)/3)
	if size := s.DBSize(); size != remaining+1 {
		t.Fatalf("DBSize = %d, want %d", size, remaining+1)
	}
}
