package chunker

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"testing"
)

// memPut is a fake PutFunc for tests: it keeps each chunk in memory so the
// test can check exactly which bytes went into which chunk.
func memPut(chunks *[][]byte) PutFunc {
	return func(r io.Reader) (string, int64, error) {
		b, err := io.ReadAll(r)
		if err != nil {
			return "", 0, err
		}
		*chunks = append(*chunks, b)
		sum := sha256.Sum256(b)
		return hex.EncodeToString(sum[:]), int64(len(b)), nil
	}
}

func TestSplit(t *testing.T) {
	const size = 4 // tiny chunks make the edge cases easy to see

	// Table-driven test: each row is one input length and the chunk
	// sizes we expect for it.
	cases := []struct {
		name  string
		input int
		want  []int64
	}{
		{"empty input", 0, nil},
		{"smaller than one chunk", 3, []int64{3}},
		{"exactly one chunk", 4, []int64{4}},
		{"one byte over", 5, []int64{4, 1}},
		{"several chunks", 14, []int64{4, 4, 4, 2}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			input := make([]byte, tc.input)
			for i := range input {
				input[i] = byte(i) // distinct bytes, so order mistakes show up
			}

			var chunks [][]byte
			refs, err := Split(bytes.NewReader(input), size, memPut(&chunks))
			if err != nil {
				t.Fatalf("Split: %v", err)
			}

			if len(refs) != len(tc.want) {
				t.Fatalf("got %d chunks, want %d", len(refs), len(tc.want))
			}
			for i, ref := range refs {
				if ref.Size != tc.want[i] {
					t.Errorf("chunk %d: size %d, want %d", i, ref.Size, tc.want[i])
				}
			}

			// Joining the chunks back together must give the original bytes.
			if got := bytes.Join(chunks, nil); !bytes.Equal(got, input) {
				t.Errorf("rejoined chunks differ from the input")
			}
		})
	}
}

func TestSplitRejectsBadSize(t *testing.T) {
	var chunks [][]byte
	if _, err := Split(bytes.NewReader([]byte("x")), 0, memPut(&chunks)); err == nil {
		t.Fatal("expected an error for size 0")
	}
}
