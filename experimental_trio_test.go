package brrr

import (
	"bytes"
	"testing"

	"github.com/molecule-man/go-brrr/internal/encoder"
)

func TestExperimentalTrioQ6RoundTrip(t *testing.T) {
	input := bytes.Repeat([]byte("The quick brown fox jumps over the lazy dog. "), 4096)
	input = append(input, bytes.Repeat([]byte("brotli-trio-parser-json-ish:{\"alpha\":123,\"beta\":456}\n"), 2048)...)

	compressed := compressExperimentalTrioQ6(t, input, defaultLGWin)
	got, err := Decompress(compressed)
	if err != nil {
		t.Fatalf("Decompress experimental stream: %v", err)
	}
	if !bytes.Equal(got, input) {
		t.Fatalf("round-trip mismatch: got %d bytes, want %d", len(got), len(input))
	}
}

func TestExperimentalTrioQ6SmallWindowFallsBack(t *testing.T) {
	input := bytes.Repeat([]byte("small-window fallback input "), 8192)

	got := compressExperimentalTrioQ6(t, input, 16)

	var wantBuf bytes.Buffer
	w, err := NewWriterOptions(&wantBuf, 6, WriterOptions{LGWin: 16, SizeHint: uint(len(input))})
	if err != nil {
		t.Fatalf("NewWriterOptions: %v", err)
	}
	if _, err := w.Write(input); err != nil {
		t.Fatalf("regular Write: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("regular Close: %v", err)
	}

	if !bytes.Equal(got, wantBuf.Bytes()) {
		t.Fatalf("fallback output differs from regular q6: got %d bytes, want %d", len(got), wantBuf.Len())
	}
}

func compressExperimentalTrioQ6(t *testing.T, input []byte, lgwin int) []byte {
	t.Helper()
	var buf bytes.Buffer
	c := encoder.NewExperimentalTrioQ6Compressor(lgwin, uint(len(input)))
	defer c.Release()
	if _, err := c.Write(&buf, input); err != nil {
		t.Fatalf("experimental Write: %v", err)
	}
	if err := c.Close(&buf); err != nil {
		t.Fatalf("experimental Close: %v", err)
	}
	return buf.Bytes()
}
