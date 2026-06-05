package encoder

import (
	"io"
	"testing"

	"github.com/molecule-man/go-brrr/internal/core"
)

func TestEncoderSplitResetClearsQ6HasherPick(t *testing.T) {
	e := &encoderSplit{q6HasherPick: pickTrioQ6Hasher}

	e.reset(6, 22, trioQ6MinInputSize)

	if e.q6HasherPick != nil {
		t.Fatal("reset left q6HasherPick set")
	}
}

func TestAcquireEncoderSplitSetsQ6HasherPickAndResetPreservesIt(t *testing.T) {
	e := acquireEncoderSplit(6, 22, trioQ6MinInputSize, pickTrioQ6Hasher)

	if e.q6HasherPick == nil {
		t.Fatal("acquire left q6HasherPick unset")
	}

	e.Reset()

	if e.q6HasherPick == nil {
		t.Fatal("Reset cleared q6HasherPick")
	}

	e.Release()

	e = acquireEncoderSplit(6, 22, trioQ6MinInputSize, nil)
	defer e.Release()

	if e.q6HasherPick != nil {
		t.Fatal("plain acquire left q6HasherPick set")
	}
}

func TestExperimentalTrioQ6HasherReleasesToPool(t *testing.T) {
	input := make([]byte, trioQ6MinInputSize)
	for i := range input {
		input[i] = byte(i)
	}

	c := NewExperimentalTrioQ6Compressor(22, uint(len(input))).(*encoderSplit)
	if _, err := c.Write(io.Discard, input); err != nil {
		t.Fatalf("experimental Write: %v", err)
	}
	if _, ok := c.hasher.(*hTrioQ6); !ok {
		t.Fatalf("experimental hasher = %T, want *hTrioQ6", c.hasher)
	}
	c.Release()

	plain := NewCompressor(6, 22, uint(len(input))).(*encoderSplit)
	defer plain.Release()
	if _, ok := plain.prevHasher.(*hTrioQ6); ok {
		t.Fatal("plain q6 acquired stale hTrioQ6 as prevHasher")
	}
}

func TestTrioQ6PolicyAndMaxDistance(t *testing.T) {
	var s encodeState
	s.reset(6, 22, 512<<10)
	s.inputPos = 256 << 10
	s.mask = 1<<20 - 1

	if !trioQ6Active(&s, 256<<10, 0) {
		t.Fatal("trioQ6Active rejected eligible q6 block")
	}
	if got, want := trioQ6MaxDistance(&s), 512<<10; got != want {
		t.Fatalf("trioQ6MaxDistance = %d, want %d", got, want)
	}

	s.compound.numChunks = 1
	if trioQ6Active(&s, 256<<10, 0) {
		t.Fatal("trioQ6Active accepted compound dictionary input")
	}

	s.compound.numChunks = 0
	s.lgwin = 18
	if got, want := trioQ6MaxDistance(&s), (1<<18)-int(core.WindowGap); got != want {
		t.Fatalf("trioQ6MaxDistance with small window = %d, want %d", got, want)
	}
}
