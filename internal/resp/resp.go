// Package resp implements the subset of the Redis RESP2 protocol used by
// PocketKV. Commands are arrays of bulk strings; replies use simple strings,
// errors, integers, bulk strings and arrays.
package resp

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

const (
	MaxArgs         = 1024
	MaxBulk         = 5 * 1024 * 1024
	MaxCommandBytes = 8 * 1024 * 1024
)

// ProtocolError means the client sent bytes that are not valid RESP2 or inline
// syntax. The server sends an error and closes the connection.
type ProtocolError struct {
	Msg string
}

func (e *ProtocolError) Error() string { return e.Msg }

func IsProtocolError(err error) bool {
	var target *ProtocolError
	return errors.As(err, &target)
}

type Type byte

const (
	SimpleString Type = '+'
	Error        Type = '-'
	Integer      Type = ':'
	BulkString   Type = '$'
	Array        Type = '*'
)

// Value is one RESP2 reply value.
type Value struct {
	Type  Type
	Str   string
	Int   int64
	Array []Value
	Null  bool
}

func Simple(s string) Value    { return Value{Type: SimpleString, Str: s} }
func Err(msg string) Value     { return Value{Type: Error, Str: msg} }
func Int(n int64) Value        { return Value{Type: Integer, Int: n} }
func Bulk(s string) Value      { return Value{Type: BulkString, Str: s} }
func BulkBytes(b []byte) Value { return Value{Type: BulkString, Str: string(b)} }
func NullBulk() Value          { return Value{Type: BulkString, Null: true} }
func NullArray() Value         { return Value{Type: Array, Null: true} }
func ArrayVal(values ...Value) Value {
	return Value{Type: Array, Array: values}
}

func readLine(r *bufio.Reader) (string, error) {
	slice, err := r.ReadSlice('\n')
	if err != nil {
		if errors.Is(err, bufio.ErrBufferFull) {
			return "", &ProtocolError{Msg: "line too long"}
		}
		if errors.Is(err, io.EOF) {
			if len(slice) > 0 {
				return "", io.ErrUnexpectedEOF
			}
			return "", io.EOF
		}
		return "", err
	}
	if len(slice) >= 2 && slice[len(slice)-2] == '\r' {
		return string(slice[:len(slice)-2]), nil
	}
	return string(slice[:len(slice)-1]), nil
}

// ReadCommand reads one command as a list of arguments. It accepts RESP arrays
// of bulk strings and simple inline commands such as "PING\r\n".
func ReadCommand(r *bufio.Reader) ([]string, error) {
	first, err := r.ReadByte()
	if err != nil {
		return nil, err
	}
	if first != '*' {
		rest, err := readLine(r)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil, io.ErrUnexpectedEOF
			}
			return nil, err
		}
		return strings.Fields(string(first) + rest), nil
	}

	header, err := readLine(r)
	if err != nil {
		if errors.Is(err, io.EOF) {
			return nil, io.ErrUnexpectedEOF
		}
		return nil, err
	}
	count, err := strconv.Atoi(header)
	if err != nil || count > MaxArgs || count < 0 {
		return nil, &ProtocolError{Msg: "invalid multibulk length"}
	}
	if count == 0 {
		return []string{}, nil
	}

	args := make([]string, 0, count)
	totalBytes := 0
	for i := 0; i < count; i++ {
		marker, err := r.ReadByte()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil, io.ErrUnexpectedEOF
			}
			return nil, err
		}
		if marker != '$' {
			return nil, &ProtocolError{Msg: "expected bulk string marker"}
		}
		lengthLine, err := readLine(r)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil, io.ErrUnexpectedEOF
			}
			return nil, err
		}
		length, err := strconv.Atoi(lengthLine)
		if err != nil || length < 0 || length > MaxBulk {
			return nil, &ProtocolError{Msg: "invalid bulk length"}
		}
		if length > MaxCommandBytes-totalBytes {
			return nil, &ProtocolError{Msg: "command too large"}
		}
		totalBytes += length
		buf := make([]byte, length)
		if _, err := io.ReadFull(r, buf); err != nil {
			if errors.Is(err, io.EOF) {
				return nil, io.ErrUnexpectedEOF
			}
			return nil, err
		}
		cr, err := r.ReadByte()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil, io.ErrUnexpectedEOF
			}
			return nil, err
		}
		lf, err := r.ReadByte()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil, io.ErrUnexpectedEOF
			}
			return nil, err
		}
		if cr != '\r' || lf != '\n' {
			return nil, &ProtocolError{Msg: "bulk string missing CRLF terminator"}
		}
		args = append(args, string(buf))
	}
	return args, nil
}

// EncodeCommand returns a RESP array of bulk strings. It is used for the
// append-only file and by the benchmark client.
func EncodeCommand(args []string) []byte {
	var b bytes.Buffer
	fmt.Fprintf(&b, "*%d\r\n", len(args))
	for _, arg := range args {
		fmt.Fprintf(&b, "$%d\r\n", len(arg))
		b.WriteString(arg)
		b.WriteString("\r\n")
	}
	return b.Bytes()
}

func WriteCommand(w io.Writer, args []string) error {
	_, err := w.Write(EncodeCommand(args))
	return err
}

func sanitizeError(msg string) string {
	return strings.NewReplacer("\r", " ", "\n", " ").Replace(msg)
}

func WriteValue(w *bufio.Writer, v Value) error {
	switch v.Type {
	case SimpleString:
		if err := w.WriteByte('+'); err != nil {
			return err
		}
		if _, err := w.WriteString(strings.NewReplacer("\r", " ", "\n", " ").Replace(v.Str)); err != nil {
			return err
		}
		_, err := w.WriteString("\r\n")
		return err
	case Error:
		if err := w.WriteByte('-'); err != nil {
			return err
		}
		if _, err := w.WriteString(sanitizeError(v.Str)); err != nil {
			return err
		}
		_, err := w.WriteString("\r\n")
		return err
	case Integer:
		_, err := fmt.Fprintf(w, ":%d\r\n", v.Int)
		return err
	case BulkString:
		if v.Null {
			_, err := w.WriteString("$-1\r\n")
			return err
		}
		if _, err := fmt.Fprintf(w, "$%d\r\n", len(v.Str)); err != nil {
			return err
		}
		if _, err := w.WriteString(v.Str); err != nil {
			return err
		}
		_, err := w.WriteString("\r\n")
		return err
	case Array:
		if v.Null {
			_, err := w.WriteString("*-1\r\n")
			return err
		}
		if _, err := fmt.Fprintf(w, "*%d\r\n", len(v.Array)); err != nil {
			return err
		}
		for _, item := range v.Array {
			if err := WriteValue(w, item); err != nil {
				return err
			}
		}
		return nil
	default:
		return fmt.Errorf("unknown RESP value type %q", v.Type)
	}
}

// ReadValue reads one RESP2 reply. It is used by tests and client tools.
func ReadValue(r *bufio.Reader) (Value, error) {
	return readValue(r, 0)
}

func readValue(r *bufio.Reader, depth int) (Value, error) {
	if depth > 32 {
		return Value{}, &ProtocolError{Msg: "reply nested too deeply"}
	}
	marker, err := r.ReadByte()
	if err != nil {
		return Value{}, err
	}
	switch Type(marker) {
	case SimpleString, Error:
		line, err := readLine(r)
		if err != nil {
			return Value{}, err
		}
		return Value{Type: Type(marker), Str: line}, nil
	case Integer:
		line, err := readLine(r)
		if err != nil {
			return Value{}, err
		}
		n, err := strconv.ParseInt(line, 10, 64)
		if err != nil {
			return Value{}, &ProtocolError{Msg: "invalid integer reply"}
		}
		return Int(n), nil
	case BulkString:
		line, err := readLine(r)
		if err != nil {
			return Value{}, err
		}
		length, err := strconv.Atoi(line)
		if err != nil || length < -1 || length > MaxBulk {
			return Value{}, &ProtocolError{Msg: "invalid bulk length"}
		}
		if length == -1 {
			return NullBulk(), nil
		}
		buf := make([]byte, length)
		if _, err := io.ReadFull(r, buf); err != nil {
			return Value{}, err
		}
		crlf := make([]byte, 2)
		if _, err := io.ReadFull(r, crlf); err != nil {
			return Value{}, err
		}
		if crlf[0] != '\r' || crlf[1] != '\n' {
			return Value{}, &ProtocolError{Msg: "bulk string missing CRLF terminator"}
		}
		return BulkBytes(buf), nil
	case Array:
		line, err := readLine(r)
		if err != nil {
			return Value{}, err
		}
		count, err := strconv.Atoi(line)
		if err != nil || count < -1 || count > MaxArgs {
			return Value{}, &ProtocolError{Msg: "invalid array length"}
		}
		if count == -1 {
			return NullArray(), nil
		}
		items := make([]Value, 0, count)
		for i := 0; i < count; i++ {
			item, err := readValue(r, depth+1)
			if err != nil {
				return Value{}, err
			}
			items = append(items, item)
		}
		return ArrayVal(items...), nil
	default:
		return Value{}, &ProtocolError{Msg: fmt.Sprintf("invalid reply marker %q", marker)}
	}
}

// HasCompleteCommand reports whether data already buffered by a client reader
// contains at least one complete command. The server uses it to decide whether
// to flush pipelined replies or flush before a blocking read.
func HasCompleteCommand(data []byte) bool {
	if len(data) == 0 {
		return false
	}
	if data[0] != '*' {
		return bytes.IndexByte(data, '\n') >= 0
	}
	lineEnd := bytes.Index(data, []byte("\r\n"))
	if lineEnd < 0 {
		return false
	}
	count, err := strconv.Atoi(string(data[1:lineEnd]))
	if err != nil || count < 0 || count > MaxArgs {
		return true
	}
	pos := lineEnd + 2
	for i := 0; i < count; i++ {
		if pos >= len(data) {
			return false
		}
		if data[pos] != '$' {
			return true
		}
		end := bytes.Index(data[pos:], []byte("\r\n"))
		if end < 0 {
			return false
		}
		length, err := strconv.Atoi(string(data[pos+1 : pos+end]))
		if err != nil || length < 0 || length > MaxBulk {
			return true
		}
		pos += end + 2
		if len(data)-pos < length+2 {
			return false
		}
		pos += length + 2
	}
	return true
}
