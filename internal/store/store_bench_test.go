package store

import (
	"strconv"
	"testing"
)

func benchKeys(n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = "bench:" + strconv.Itoa(i)
	}
	return keys
}

func BenchmarkStoreSetParallel(b *testing.B) {
	s := New()
	keys := benchKeys(1024)
	value := []byte("value-0123456789-0123456789-0123456789-0123456789-0123456789-0123456789")
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			s.Set(keys[i&1023], value, SetOptions{})
			i++
		}
	})
}

func BenchmarkStoreGetParallel(b *testing.B) {
	s := New()
	keys := benchKeys(1024)
	value := []byte("value-0123456789")
	for _, key := range keys {
		s.Set(key, value, SetOptions{})
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			if _, ok := s.Get(keys[i&1023]); !ok {
				b.Error("key missing")
			}
			i++
		}
	})
}

func BenchmarkStoreIncrParallel(b *testing.B) {
	s := New()
	keys := benchKeys(1024)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			if _, _, err := s.IncrBy(keys[i&1023], 1); err != nil {
				b.Error(err)
			}
			i++
		}
	})
}
