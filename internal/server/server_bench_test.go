package server

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"testing"

	"github.com/auzzybuilds/pocketkv/internal/resp"
)

func benchBatch(batchSize int, value string) []byte {
	batch := make([]byte, 0, batchSize*80)
	for i := 0; i < batchSize; i++ {
		batch = append(batch, resp.EncodeCommand([]string{"SET", fmt.Sprintf("bench:%d", i), value})...)
	}
	return batch
}

func BenchmarkServerPipelinedSet(b *testing.B) {
	_, addr := startTestServer(b, Options{})
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		b.Fatal(err)
	}
	defer conn.Close()
	reader := bufio.NewReaderSize(conn, 64*1024)
	writer := bufio.NewWriterSize(conn, 64*1024)

	const batchSize = 100
	batch := benchBatch(batchSize, strings.Repeat("v", 64))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := writer.Write(batch); err != nil {
			b.Fatal(err)
		}
		if err := writer.Flush(); err != nil {
			b.Fatal(err)
		}
		for j := 0; j < batchSize; j++ {
			reply, err := resp.ReadValue(reader)
			if err != nil {
				b.Fatal(err)
			}
			if reply.Type != resp.SimpleString || reply.Str != "OK" {
				b.Fatalf("reply = %#v", reply)
			}
		}
	}
	elapsed := b.Elapsed()
	b.ReportMetric(float64(b.N*batchSize)/elapsed.Seconds(), "ops/s")
	b.ReportMetric(float64(elapsed.Nanoseconds())/float64(b.N*batchSize), "ns/cmd")
}

func BenchmarkServerPipelinedGet(b *testing.B) {
	_, addr := startTestServer(b, Options{})
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		b.Fatal(err)
	}
	defer conn.Close()
	reader := bufio.NewReaderSize(conn, 64*1024)
	writer := bufio.NewWriterSize(conn, 64*1024)

	const batchSize = 100
	value := strings.Repeat("v", 64)
	// Preload keys using the same pipelined connection.
	if _, err := writer.Write(benchBatch(batchSize, value)); err != nil {
		b.Fatal(err)
	}
	if err := writer.Flush(); err != nil {
		b.Fatal(err)
	}
	for i := 0; i < batchSize; i++ {
		if _, err := resp.ReadValue(reader); err != nil {
			b.Fatal(err)
		}
	}

	batch := make([]byte, 0, batchSize*30)
	for i := 0; i < batchSize; i++ {
		batch = append(batch, resp.EncodeCommand([]string{"GET", fmt.Sprintf("bench:%d", i)})...)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := writer.Write(batch); err != nil {
			b.Fatal(err)
		}
		if err := writer.Flush(); err != nil {
			b.Fatal(err)
		}
		for j := 0; j < batchSize; j++ {
			reply, err := resp.ReadValue(reader)
			if err != nil {
				b.Fatal(err)
			}
			if reply.Type != resp.BulkString || reply.Null || len(reply.Str) != len(value) {
				b.Fatalf("reply = %#v", reply)
			}
		}
	}
	elapsed := b.Elapsed()
	b.ReportMetric(float64(b.N*batchSize)/elapsed.Seconds(), "ops/s")
	b.ReportMetric(float64(elapsed.Nanoseconds())/float64(b.N*batchSize), "ns/cmd")
}
