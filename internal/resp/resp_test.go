package resp

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
)

func TestReadCommandRESPArray(t *testing.T) {
	input := "*3\r\n$3\r\nSET\r\n$5\r\nhello\r\n$12\r\nline1\r\nline2\r\n"
	r := bufio.NewReader(strings.NewReader(input))
	args, err := ReadCommand(r)
	if err != nil {
		t.Fatalf("ReadCommand error: %v", err)
	}
	want := []string{"SET", "hello", "line1\r\nline2"}
	if len(args) != len(want) {
		t.Fatalf("args = %#v, want %#v", args, want)
	}
	for i := range want {
		if args[i] != want[i] {
			t.Fatalf("args[%d] = %q, want %q", i, args[i], want[i])
		}
	}
}

func TestReadCommandInline(t *testing.T) {
	r := bufio.NewReader(strings.NewReader("PING\r\nSET key value with spaces\r\n*0\r\n"))
	args, err := ReadCommand(r)
	if err != nil || len(args) != 1 || args[0] != "PING" {
		t.Fatalf("PING => %#v, %v", args, err)
	}
	args, err = ReadCommand(r)
	if err != nil {
		t.Fatalf("inline SET error: %v", err)
	}
	want := []string{"SET", "key", "value", "with", "spaces"}
	if strings.Join(args, "|") != strings.Join(want, "|") {
		t.Fatalf("inline args = %#v, want %#v", args, want)
	}
	args, err = ReadCommand(r)
	if err != nil || len(args) != 0 {
		t.Fatalf("empty array => %#v, %v", args, err)
	}
}

func TestReadCommandProtocolErrors(t *testing.T) {
	cases := []string{
		"*x\r\n",
		"*100000\r\n",
		"*-1\r\n",
		"*1\r\n+notbulk\r\n",
		"*1\r\n$-1\r\n",
		"*1\r\n$abc\r\n",
		"*1\r\n$3\r\nabcXX",
		"*1\r\n$" + strings.Repeat("9", 10) + "\r\n",
	}
	for _, input := range cases {
		_, err := ReadCommand(bufio.NewReader(strings.NewReader(input)))
		if !IsProtocolError(err) {
			t.Errorf("input %q: err = %v, want ProtocolError", input, err)
		}
	}
}

func TestReadCommandRejectsOversizedTotalPayload(t *testing.T) {
	// The first bulk is at the 5 MiB per-value limit. The second bulk header
	// pushes the declared command payload past the 8 MiB total cap, so the
	// parser rejects it before allocating the second payload.
	input := "*2\r\n$5242880\r\n" + strings.Repeat("a", 5242880) + "\r\n$4194304\r\n"
	_, err := ReadCommand(bufio.NewReader(strings.NewReader(input)))
	if !IsProtocolError(err) || !strings.Contains(err.Error(), "command too large") {
		t.Fatalf("err = %v, want ProtocolError command too large", err)
	}
}

func TestReadCommandTruncated(t *testing.T) {
	cases := []string{"*", "*2\r\n", "*2\r\n$4\r\nECHO\r\n", "*2\r\n$4\r\nECHO\r\n$5\r\nhel", "PING"}
	for _, input := range cases {
		_, err := ReadCommand(bufio.NewReader(strings.NewReader(input)))
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Errorf("input %q: err = %v, want ErrUnexpectedEOF", input, err)
		}
	}
}

func TestCommandRoundTripBinary(t *testing.T) {
	value := string([]byte{0, 1, '\r', '\n', '$', '*', 255})
	encoded := EncodeCommand([]string{"SET", "binary", value})
	args, err := ReadCommand(bufio.NewReader(bytes.NewReader(encoded)))
	if err != nil {
		t.Fatalf("ReadCommand: %v", err)
	}
	if len(args) != 3 || args[0] != "SET" || args[1] != "binary" || args[2] != value {
		t.Fatalf("round trip mismatch: %#v", args)
	}
}

func TestValueRoundTrip(t *testing.T) {
	values := []Value{
		Simple("OK"),
		Err("ERR bad\r\nthing"),
		Int(-42),
		Bulk("hello\r\nworld"),
		Bulk(""),
		NullBulk(),
		ArrayVal(Bulk("a"), NullBulk(), Int(7), ArrayVal()),
		NullArray(),
	}
	var buf bytes.Buffer
	w := bufio.NewWriter(&buf)
	for _, value := range values {
		if err := WriteValue(w, value); err != nil {
			t.Fatalf("WriteValue(%v): %v", value, err)
		}
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	r := bufio.NewReader(&buf)
	for i, want := range values {
		got, err := ReadValue(r)
		if err != nil {
			t.Fatalf("ReadValue[%d]: %v", i, err)
		}
		if want.Type == Error {
			if got.Type != Error || got.Str != "ERR bad  thing" {
				t.Fatalf("sanitized error = %#v", got)
			}
			continue
		}
		if !valuesEqual(got, want) {
			t.Fatalf("value[%d] = %#v, want %#v", i, got, want)
		}
	}
}

func valuesEqual(a, b Value) bool {
	if a.Type != b.Type || a.Str != b.Str || a.Int != b.Int || a.Null != b.Null || len(a.Array) != len(b.Array) {
		return false
	}
	for i := range a.Array {
		if !valuesEqual(a.Array[i], b.Array[i]) {
			return false
		}
	}
	return true
}

func TestHasCompleteCommand(t *testing.T) {
	full := "*2\r\n$4\r\nECHO\r\n$5\r\nhello\r\n"
	cases := []struct {
		name string
		data string
		want bool
	}{
		{"empty", "", false},
		{"inline partial", "PING", false},
		{"inline complete", "PING\r\n", true},
		{"partial header", "*2\r\n", false},
		{"partial args", "*2\r\n$4\r\nECHO\r\n$5\r\nhel", false},
		{"complete", full, true},
		{"pipelined", full + full, true},
		{"value with CRLF", "*1\r\n$4\r\na\r\nb\r\n", true},
		{"invalid header", "*x\r\n", true},
	}
	for _, tc := range cases {
		if got := HasCompleteCommand([]byte(tc.data)); got != tc.want {
			t.Errorf("%s: HasCompleteCommand = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestReadValueErrors(t *testing.T) {
	for _, input := range []string{"?bad\r\n", ":abc\r\n", "$abc\r\n", "*-2\r\n"} {
		_, err := ReadValue(bufio.NewReader(strings.NewReader(input)))
		if !IsProtocolError(err) {
			t.Errorf("input %q: err = %v, want ProtocolError", input, err)
		}
	}
	deep := strings.Repeat("*1\r\n", 40) + "+x\r\n"
	_, err := ReadValue(bufio.NewReader(strings.NewReader(deep)))
	if !IsProtocolError(err) {
		t.Fatalf("deep nesting err = %v, want ProtocolError", err)
	}
}
