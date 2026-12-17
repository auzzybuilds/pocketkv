// Command bench is a small concurrent load generator for a running PocketKV
// server. It speaks RESP directly over TCP.
package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/auzzybuilds/pocketkv/internal/resp"
)

type result struct {
	Mode          string  `json:"mode"`
	Clients       int     `json:"clients"`
	Operations    int     `json:"operations"`
	Pipeline      int     `json:"pipeline"`
	ValueSize     int     `json:"value_size"`
	Keys          int     `json:"keys"`
	ElapsedSec    float64 `json:"elapsed_seconds"`
	OpsPerSecond  float64 `json:"ops_per_second"`
	Errors        int64   `json:"errors"`
	P50BatchMs    float64 `json:"p50_batch_ms"`
	P95BatchMs    float64 `json:"p95_batch_ms"`
	P99BatchMs    float64 `json:"p99_batch_ms"`
	TotalCommands int64   `json:"total_commands"`
}

type client struct {
	conn   net.Conn
	reader *bufio.Reader
	writer *bufio.Writer
}

func dial(addr string) (*client, error) {
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return nil, err
	}
	return &client{
		conn:   conn,
		reader: bufio.NewReaderSize(conn, 64*1024),
		writer: bufio.NewWriterSize(conn, 64*1024),
	}, nil
}

func (c *client) close() { _ = c.conn.Close() }

func (c *client) preload(keys, valueSize, batch int) error {
	value := strings.Repeat("v", valueSize)
	for start := 0; start < keys; start += batch {
		end := start + batch
		if end > keys {
			end = keys
		}
		for i := start; i < end; i++ {
			if _, err := c.writer.Write(resp.EncodeCommand([]string{"SET", fmt.Sprintf("bench:%d", i), value})); err != nil {
				return err
			}
		}
		if err := c.writer.Flush(); err != nil {
			return err
		}
		for i := start; i < end; i++ {
			reply, err := resp.ReadValue(c.reader)
			if err != nil {
				return err
			}
			if reply.Type == resp.Error {
				return errors.New(reply.Str)
			}
		}
	}
	return nil
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	index := int(float64(len(sorted)-1) * p)
	if index < 0 {
		index = 0
	}
	if index >= len(sorted) {
		index = len(sorted) - 1
	}
	return sorted[index]
}

func main() {
	addr := flag.String("addr", "127.0.0.1:6380", "server address")
	mode := flag.String("mode", "mixed", "set, get or mixed")
	clientsFlag := flag.Int("clients", 50, "number of concurrent connections")
	requests := flag.Int("requests", 200000, "total operations to run")
	pipeline := flag.Int("pipeline", 1, "commands sent per batch before reading replies")
	valueSize := flag.Int("value-size", 64, "value size in bytes")
	keys := flag.Int("keys", 10000, "number of preloaded keys for GET")
	flag.Parse()

	if *mode != "set" && *mode != "get" && *mode != "mixed" {
		fmt.Fprintln(os.Stderr, "mode must be set, get or mixed")
		os.Exit(2)
	}
	if *clientsFlag <= 0 || *requests <= 0 || *pipeline <= 0 || *keys <= 0 || *valueSize < 0 {
		fmt.Fprintln(os.Stderr, "clients, requests, pipeline and keys must be positive; value-size must be non-negative")
		os.Exit(2)
	}

	// Preload keys for GET and mixed modes.
	if *mode != "set" {
		loader, err := dial(*addr)
		if err != nil {
			fmt.Fprintln(os.Stderr, "connect:", err)
			os.Exit(1)
		}
		if err := loader.preload(*keys, *valueSize, 200); err != nil {
			loader.close()
			fmt.Fprintln(os.Stderr, "preload:", err)
			os.Exit(1)
		}
		loader.close()
	}

	clients := make([]*client, *clientsFlag)
	for i := range clients {
		c, err := dial(*addr)
		if err != nil {
			fmt.Fprintln(os.Stderr, "connect:", err)
			os.Exit(1)
		}
		clients[i] = c
	}
	defer func() {
		for _, c := range clients {
			c.close()
		}
	}()

	perClient := *requests / *clientsFlag
	if perClient == 0 {
		perClient = 1
	}
	actualOps := perClient * *clientsFlag
	value := strings.Repeat("v", *valueSize)

	var errorsCount atomic.Int64
	var totalCommands atomic.Int64
	latenciesPerClient := make([][]float64, *clientsFlag)
	var startBarrier sync.WaitGroup
	var done sync.WaitGroup
	startBarrier.Add(1)

	start := time.Now()
	for ci, c := range clients {
		done.Add(1)
		go func(clientIndex int, cl *client) {
			defer done.Done()
			startBarrier.Wait()

			opsLeft := perClient
			sequence := 0
			batchLatencies := make([]float64, 0, perClient/(*pipeline)+1)
			for opsLeft > 0 {
				batchSize := *pipeline
				if batchSize > opsLeft {
					batchSize = opsLeft
				}
				begin := time.Now()
				for i := 0; i < batchSize; i++ {
					var args []string
					switch *mode {
					case "set":
						args = []string{"SET", fmt.Sprintf("bench:set:%d:%d", clientIndex, sequence), value}
						sequence++
					case "get":
						keyIndex := (clientIndex*perClient + sequence) % *keys
						args = []string{"GET", fmt.Sprintf("bench:%d", keyIndex)}
						sequence++
					default:
						if (clientIndex*perClient+sequence)%2 == 0 {
							keyIndex := (clientIndex*perClient + sequence) % *keys
							args = []string{"GET", fmt.Sprintf("bench:%d", keyIndex)}
						} else {
							args = []string{"SET", fmt.Sprintf("bench:set:%d:%d", clientIndex, sequence), value}
						}
						sequence++
					}
					if _, err := cl.writer.Write(resp.EncodeCommand(args)); err != nil {
						errorsCount.Add(1)
						return
					}
				}
				if err := cl.writer.Flush(); err != nil {
					errorsCount.Add(1)
					return
				}
				for i := 0; i < batchSize; i++ {
					reply, err := resp.ReadValue(cl.reader)
					if err != nil {
						errorsCount.Add(1)
						return
					}
					totalCommands.Add(1)
					if reply.Type == resp.Error {
						errorsCount.Add(1)
					}
				}
				batchLatencies = append(batchLatencies, float64(time.Since(begin).Microseconds())/1000.0)
				opsLeft -= batchSize
			}
			latenciesPerClient[clientIndex] = batchLatencies
		}(ci, c)
	}
	startBarrier.Done()
	done.Wait()
	elapsed := time.Since(start)

	allLatencies := make([]float64, 0)
	for _, lats := range latenciesPerClient {
		allLatencies = append(allLatencies, lats...)
	}
	sort.Float64s(allLatencies)

	output := result{
		Mode:          *mode,
		Clients:       *clientsFlag,
		Operations:    actualOps,
		Pipeline:      *pipeline,
		ValueSize:     *valueSize,
		Keys:          *keys,
		ElapsedSec:    elapsed.Seconds(),
		OpsPerSecond:  float64(actualOps) / elapsed.Seconds(),
		Errors:        errorsCount.Load(),
		P50BatchMs:    percentile(allLatencies, 0.50),
		P95BatchMs:    percentile(allLatencies, 0.95),
		P99BatchMs:    percentile(allLatencies, 0.99),
		TotalCommands: totalCommands.Load(),
	}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(output); err != nil {
		fmt.Fprintln(os.Stderr, "encode:", err)
		os.Exit(1)
	}
	if output.Errors > 0 {
		os.Exit(1)
	}
}
