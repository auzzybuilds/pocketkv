package server

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/auzzybuilds/pocketkv/internal/resp"
	"github.com/auzzybuilds/pocketkv/internal/store"
)

const (
	snapshotFilename = "snapshot.bin"
	aofFilename      = "appendonly.aof"
	snapshotMagic    = "POCKETKV"
	snapshotVersion  = uint32(1)
	maxSnapshotSize  = 512 * 1024 * 1024
)

type aofWriter struct {
	mu        sync.Mutex
	file      *os.File
	path      string
	fsyncMode string
	lastErr   error
	stop      chan struct{}
	wg        sync.WaitGroup
}

func newAOFWriter(path, fsyncMode string) (*aofWriter, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	w := &aofWriter{
		file:      file,
		path:      path,
		fsyncMode: fsyncMode,
		stop:      make(chan struct{}),
	}
	if fsyncMode == "everysec" {
		w.wg.Add(1)
		go w.fsyncLoop()
	}
	return w, nil
}

func (a *aofWriter) fsyncLoop() {
	defer a.wg.Done()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			a.mu.Lock()
			if a.file != nil {
				if err := a.file.Sync(); err != nil && a.lastErr == nil {
					a.lastErr = err
				}
			}
			a.mu.Unlock()
		case <-a.stop:
			return
		}
	}
}

func (a *aofWriter) Append(args []string) error {
	data := resp.EncodeCommand(args)
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.lastErr != nil {
		return a.lastErr
	}
	if a.file == nil {
		return errors.New("append-only file is closed")
	}
	if _, err := a.file.Write(data); err != nil {
		a.lastErr = err
		return err
	}
	if a.fsyncMode == "always" {
		if err := a.file.Sync(); err != nil {
			a.lastErr = err
			return err
		}
	}
	return nil
}

func (a *aofWriter) Err() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.lastErr
}

func (a *aofWriter) Sync() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.lastErr != nil {
		return a.lastErr
	}
	if a.file == nil {
		return nil
	}
	if err := a.file.Sync(); err != nil {
		a.lastErr = err
		return err
	}
	return nil
}

func (a *aofWriter) Close() error {
	close(a.stop)
	a.wg.Wait()
	a.mu.Lock()
	defer a.mu.Unlock()
	firstErr := a.lastErr
	if a.file != nil {
		if err := a.file.Sync(); err != nil && firstErr == nil {
			firstErr = err
		}
		if err := a.file.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		a.file = nil
	}
	return firstErr
}

// Rewrite replaces the append-only file with the smallest command log that
// recreates entries. The caller must hold the server's exclusive command lock.
func (a *aofWriter) Rewrite(entries []store.Entry) error {
	tmpPath := a.path + ".rewrite.tmp"
	file, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	cleanup := func() {
		_ = file.Close()
		_ = os.Remove(tmpPath)
	}
	buffered := bufio.NewWriterSize(file, 64*1024)
	for _, entry := range entries {
		if err := resp.WriteCommand(buffered, []string{"SET", entry.Key, string(entry.Value)}); err != nil {
			cleanup()
			return err
		}
		if entry.ExpiresAt != 0 {
			if err := resp.WriteCommand(buffered, []string{"PEXPIREAT", entry.Key, strconv.FormatInt(entry.ExpiresAt, 10)}); err != nil {
				cleanup()
				return err
			}
		}
	}
	if err := buffered.Flush(); err != nil {
		cleanup()
		return err
	}
	if err := file.Sync(); err != nil {
		cleanup()
		return err
	}
	if err := file.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	if a.file != nil {
		_ = a.file.Sync()
		_ = a.file.Close()
		a.file = nil
	}
	if err := os.Rename(tmpPath, a.path); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	reopened, err := os.OpenFile(a.path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	a.file = reopened
	a.lastErr = nil
	return syncDirectory(filepath.Dir(a.path))
}

func syncDirectory(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

func writeUint32(w io.Writer, value uint32) error {
	var buf [4]byte
	binary.BigEndian.PutUint32(buf[:], value)
	_, err := w.Write(buf[:])
	return err
}

func writeUint64(w io.Writer, value uint64) error {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], value)
	_, err := w.Write(buf[:])
	return err
}

// writeSnapshot writes a CRC32-protected binary snapshot atomically: write a
// temp file, fsync it, rename over the old file, fsync the directory.
func writeSnapshot(path string, entries []store.Entry) error {
	totalSize := uint64(len(snapshotMagic) + 4 + 8 + 4)
	for _, entry := range entries {
		if len(entry.Key) > 1024 || len(entry.Value) > resp.MaxBulk {
			return errors.New("entry is too large for snapshot")
		}
		totalSize += 16 + uint64(len(entry.Key)) + uint64(len(entry.Value))
		if totalSize > maxSnapshotSize {
			return fmt.Errorf("snapshot would be larger than %d bytes", maxSnapshotSize)
		}
	}

	tmpPath := path + ".tmp"
	file, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	cleanup := func() {
		_ = file.Close()
		_ = os.Remove(tmpPath)
	}

	checksum := crc32.NewIEEE()
	mw := io.MultiWriter(file, checksum)
	bw := bufio.NewWriterSize(mw, 64*1024)
	if _, err := bw.WriteString(snapshotMagic); err != nil {
		cleanup()
		return err
	}
	if err := writeUint32(bw, snapshotVersion); err != nil {
		cleanup()
		return err
	}
	if err := writeUint64(bw, uint64(len(entries))); err != nil {
		cleanup()
		return err
	}
	for _, entry := range entries {
		if err := writeUint32(bw, uint32(len(entry.Key))); err != nil {
			cleanup()
			return err
		}
		if err := writeUint32(bw, uint32(len(entry.Value))); err != nil {
			cleanup()
			return err
		}
		if err := writeUint64(bw, uint64(entry.ExpiresAt)); err != nil {
			cleanup()
			return err
		}
		if _, err := bw.WriteString(entry.Key); err != nil {
			cleanup()
			return err
		}
		if _, err := bw.Write(entry.Value); err != nil {
			cleanup()
			return err
		}
	}
	if err := bw.Flush(); err != nil {
		cleanup()
		return err
	}
	if err := writeUint32(file, checksum.Sum32()); err != nil {
		cleanup()
		return err
	}
	if err := file.Sync(); err != nil {
		cleanup()
		return err
	}
	if err := file.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return syncDirectory(filepath.Dir(path))
}

func loadSnapshot(path string, target *store.Store) (int, error) {
	info, err := os.Stat(path)
	if err != nil {
		return 0, err
	}
	if info.Size() > maxSnapshotSize {
		return 0, fmt.Errorf("snapshot is larger than %d bytes", maxSnapshotSize)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	if len(data) < len(snapshotMagic)+4+8+4 {
		return 0, errors.New("snapshot is too short")
	}
	payload := data[:len(data)-4]
	wantCRC := binary.BigEndian.Uint32(data[len(data)-4:])
	if gotCRC := crc32.ChecksumIEEE(payload); gotCRC != wantCRC {
		return 0, errors.New("snapshot checksum mismatch")
	}
	if string(payload[:len(snapshotMagic)]) != snapshotMagic {
		return 0, errors.New("snapshot magic does not match")
	}
	pos := len(snapshotMagic)
	version := binary.BigEndian.Uint32(payload[pos : pos+4])
	pos += 4
	if version != snapshotVersion {
		return 0, fmt.Errorf("unsupported snapshot version %d", version)
	}
	count := binary.BigEndian.Uint64(payload[pos : pos+8])
	pos += 8
	if count > uint64(len(payload)) {
		return 0, errors.New("snapshot entry count is invalid")
	}

	loaded := 0
	for i := uint64(0); i < count; i++ {
		if len(payload)-pos < 4+4+8 {
			return 0, errors.New("snapshot ended inside an entry header")
		}
		keyLen := binary.BigEndian.Uint32(payload[pos : pos+4])
		valLen := binary.BigEndian.Uint32(payload[pos+4 : pos+8])
		expiresAt := int64(binary.BigEndian.Uint64(payload[pos+8 : pos+16]))
		pos += 16
		if keyLen > 1024 || valLen > resp.MaxBulk || uint64(len(payload)-pos) < uint64(keyLen)+uint64(valLen) {
			return 0, errors.New("snapshot entry length is invalid")
		}
		key := string(payload[pos : pos+int(keyLen)])
		pos += int(keyLen)
		value := payload[pos : pos+int(valLen)]
		pos += int(valLen)
		if target.Restore(key, value, expiresAt) {
			loaded++
		}
	}
	if pos != len(payload) {
		return 0, errors.New("snapshot has trailing bytes")
	}
	return loaded, nil
}

// replayAOF applies every complete command in an append-only file. A partial
// command at the tail (for example after a crash mid-write) is truncated back
// to the last complete command. Any other syntax error stops startup.
func replayAOF(path string, apply func(args []string) error) (truncated bool, err error) {
	file, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	reader := bufio.NewReaderSize(file, 64*1024)
	var goodOffset int64
	for {
		args, readErr := resp.ReadCommand(reader)
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				_ = file.Close()
				return false, nil
			}
			if errors.Is(readErr, io.ErrUnexpectedEOF) {
				_ = file.Close()
				if truncateErr := truncateFile(path, goodOffset); truncateErr != nil {
					return false, truncateErr
				}
				return true, nil
			}
			_ = file.Close()
			return false, fmt.Errorf("replay: %w", readErr)
		}
		if len(args) > 0 {
			if applyErr := apply(args); applyErr != nil {
				_ = file.Close()
				return false, fmt.Errorf("replay %q: %w", args[0], applyErr)
			}
		}
		pos, seekErr := file.Seek(0, io.SeekCurrent)
		if seekErr != nil {
			_ = file.Close()
			return false, seekErr
		}
		goodOffset = pos - int64(reader.Buffered())
	}
}

func truncateFile(path string, size int64) error {
	file, err := os.OpenFile(path, os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if err := file.Truncate(size); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	return syncDirectory(filepath.Dir(path))
}
