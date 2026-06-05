package encoder

import (
	"encoding/binary"

	"github.com/molecule-man/go-brrr/internal/core"
)

type trioTableEntry struct {
	val    uint32
	offset int32
}

type trioMatch struct {
	unmatched int
	length    int
	distance  int
}

type trioAbsoluteMatch struct {
	start int
	end   int
	match int
}

type hTrioQ6 struct {
	hasherCommon
	fallback h5b5
	history  []byte
	table5   [1 << 16]trioTableEntry
	table8   [1 << 17]trioTableEntry
	table12  [1 << 18]trioTableEntry
	matches  []trioMatch
}

const (
	trioQ6MinInputSize = 128 << 10
	trioQ6MaxInputSize = 1 << 20
)

func pickTrioQ6Hasher(e *encoderSplit, prev streamHasher) streamHasher {
	s := &e.encodeState
	pending := s.unprocessedInputSize()
	if pending <= uint64(^uint32(0)) &&
		trioQ6Active(s, uint32(pending), uint32(wrapPosition(s.lastProcessedPos))) {
		if h, ok := prev.(*hTrioQ6); ok {
			return h
		}
		releaseHasher(prev)
		return poolHTrioQ6.Get().(*hTrioQ6)
	}
	return e.chooseQ6Hasher(prev)
}

func (h *hTrioQ6) common() *hasherCommon { return &h.hasherCommon }

func (h *hTrioQ6) reset(oneShot bool, inputSize uint, data []byte) {
	h.hasherCommon.ready = true
	h.table5 = [len(h.table5)]trioTableEntry{}
	h.table8 = [len(h.table8)]trioTableEntry{}
	h.table12 = [len(h.table12)]trioTableEntry{}
	h.history = h.history[:0]
	h.matches = h.matches[:0]
	h.fallback.reset(oneShot, inputSize, data)
}

func (h *hTrioQ6) stitchToPreviousBlock(numBytes, position uint, ringBuffer []byte, ringBufferMask uint) {
	h.fallback.stitchToPreviousBlock(numBytes, position, ringBuffer, ringBufferMask)
}

func (h *hTrioQ6) createBackwardReferences(s *encodeState, bytes, wrappedPos uint32) {
	if !h.supports(s, bytes, wrappedPos) {
		h.fallback.createBackwardReferences(s, bytes, wrappedPos)
		return
	}

	start := int(wrappedPos)
	end := start + int(bytes)
	h.matches = h.findMatches(h.matches[:0], s.data[start:end], trioQ6MaxDistance(s))
	h.emitCommands(s, h.matches, uint(wrappedPos), uint(bytes))
}

func (h *hTrioQ6) supports(s *encodeState, bytes, wrappedPos uint32) bool {
	return trioQ6Active(s, bytes, wrappedPos)
}

func trioQ6Active(s *encodeState, bytes, wrappedPos uint32) bool {
	return s.quality == 6 &&
		s.lgwin > 16 &&
		s.sizeHint >= trioQ6MinInputSize &&
		s.sizeHint < trioQ6MaxInputSize &&
		s.compound.numChunks == 0 &&
		uint64(bytes) == s.inputPos-s.lastProcessedPos &&
		wrappedPos+bytes <= s.mask+1 &&
		bytes >= 20
}

// trioQ6MaxDistance is the farthest distance the parser may consider: no more
// than the advertised input size and never beyond Brotli's legal window limit.
func trioQ6MaxDistance(s *encodeState) int {
	windowLimit := (uint(1) << s.lgwin) - core.WindowGap
	if s.sizeHint == 0 || uint64(windowLimit) <= uint64(s.sizeHint) {
		return int(windowLimit)
	}
	return int(s.sizeHint)
}

func (h *hTrioQ6) emitCommands(s *encodeState, matches []trioMatch, wrappedPos, bytes uint) {
	position := wrappedPos
	posEnd := wrappedPos + bytes
	insertLength := s.lastInsertLen
	origCmdCount := uint(len(s.commands))
	maxBackwardLimit := (uint(1) << s.lgwin) - core.WindowGap

	for _, m := range matches {
		if m.unmatched > 0 {
			insertLength += uint(m.unmatched)
			position += uint(m.unmatched)
		}
		if m.length < 4 || m.distance <= 0 {
			continue
		}

		length := uint(m.length)
		distance := uint(m.distance)
		maxDistance := min(position, maxBackwardLimit)
		if distance == 0 || distance > maxDistance {
			insertLength += length
			position += length
			continue
		}

		distanceCode := computeDistanceCode(distance, maxDistance, &s.distCache)
		if distanceCode > 0 {
			s.distCache[3] = s.distCache[2]
			s.distCache[2] = s.distCache[1]
			s.distCache[1] = s.distCache[0]
			s.distCache[0] = distance
		}

		s.commands = append(s.commands, newCommandSimpleDist(insertLength, length, 0, distanceCode))
		s.numLiterals += insertLength
		insertLength = 0
		position += length
	}

	if position < posEnd {
		insertLength += posEnd - position
	}
	s.lastInsertLen = insertLength
	s.numCommands += uint(len(s.commands)) - origCmdCount
}

func (h *hTrioQ6) findMatches(dst []trioMatch, src []byte, maxDistance int) []trioMatch {
	h.compactTrioHistory(maxDistance)

	if len(src) < 20 {
		return append(dst, trioMatch{unmatched: len(src)})
	}

	nextEmit := len(h.history)
	h.history = append(h.history, src...)
	src = h.history

	var pending [3]trioAbsoluteMatch
	sLimit := int32(len(src)) - 14

mainLoop:
	for {
		s := int32(nextEmit)
		if s > sLimit {
			break mainLoop
		}

		var t int32
		var hashLengthFound int
		cv := binary.LittleEndian.Uint64(src[s:])
		extra := binary.LittleEndian.Uint32(src[s+8:])

		for {
			candidate, hashLength, found := h.trioProbeTables(src, s, cv, extra, maxDistance)

			if len(dst) > 0 {
				prevDistance := int32(dst[len(dst)-1].distance)
				repIndex := s - prevDistance + 1
				if prevDistance != 0 &&
					repIndex >= 0 &&
					binary.LittleEndian.Uint32(src[repIndex:]) == uint32(cv>>8) {
					s++
					t = repIndex
					break
				}
			}

			if found {
				t = candidate
				hashLengthFound = hashLength
				break
			}

			s += 1 + ((s - int32(nextEmit)) >> 7)
			if s > sLimit {
				break mainLoop
			}
			cv = binary.LittleEndian.Uint64(src[s:])
			extra = binary.LittleEndian.Uint32(src[s+8:])
		}

		if hashLengthFound != 0 && hashLengthFound < 12 {
			cv := binary.LittleEndian.Uint64(src[s+1:])
			extra := binary.LittleEndian.Uint32(src[s+9:])
			if candidate, hashLength, found := h.trioProbeTables12_8(src, s+1, cv, extra, maxDistance); found && hashLength > hashLengthFound {
				t = candidate
				s++
			}
		}

		pending[0] = trioExtendMatch(src, int(s), int(t), nextEmit)
		index0 := s + 1

		for {
			if pending[0].end > int(sLimit) {
				break
			}
			s = int32(max(pending[0].start+2, pending[0].end-10))

			index0 = h.trioFillTablesRange(src, index0, s-1, sLimit)

			cv = binary.LittleEndian.Uint64(src[s:])
			extra = binary.LittleEndian.Uint32(src[s+8:])
			t = -1
			if candidate, found := h.trioProbeTables12_8Store5(src, s, cv, extra, maxDistance); found {
				t = candidate
			}

			index0 = s + 1
			if t == -1 {
				break
			}

			newMatch := trioExtendMatch(src, int(s), int(t), nextEmit)
			if newMatch.end-newMatch.start <= pending[0].end-pending[0].start {
				break
			}

			pending = [3]trioAbsoluteMatch{newMatch, pending[0], pending[1]}
			dst, nextEmit = trioResolvePending(dst, nextEmit, &pending)
		}

		h.trioFillTablesRange(src, index0, int32(pending[0].end), sLimit)

		if pending[1] != (trioAbsoluteMatch{}) {
			if pending[1].end > pending[0].start {
				pending[1].end = pending[0].start
			}
			if pending[1].end-pending[1].start >= 4 {
				dst, nextEmit = trioEmit(dst, nextEmit, pending[1])
			}
		}
		dst, nextEmit = trioEmit(dst, nextEmit, pending[0])
		pending = [3]trioAbsoluteMatch{}
	}

	if nextEmit < len(src) {
		dst = append(dst, trioMatch{unmatched: len(src) - nextEmit})
	}
	return dst
}

func (h *hTrioQ6) compactTrioHistory(maxDistance int) {
	if len(h.history) <= maxDistance*2 {
		return
	}

	delta := len(h.history) - maxDistance
	copy(h.history, h.history[delta:])
	h.history = h.history[:maxDistance]

	compactTrioTable(h.table5[:], int32(delta))
	compactTrioTable(h.table8[:], int32(delta))
	compactTrioTable(h.table12[:], int32(delta))
}

func compactTrioTable(table []trioTableEntry, delta int32) {
	for i := range table {
		offset := table[i].offset - delta
		if offset < 0 {
			table[i] = trioTableEntry{}
		} else {
			table[i].offset = offset
		}
	}
}

func (h *hTrioQ6) trioProbeTables(src []byte, pos int32, cv uint64, extra uint32, maxDistance int) (candidate int32, hashLength int, found bool) {
	hash12 := h.hash12(cv, extra)
	hash8 := h.hash8(cv)
	hash5 := h.hash5(cv)
	candidate12 := h.table12[hash12]
	candidate8 := h.table8[hash8]
	candidate5 := h.table5[hash5]

	entry := trioTableEntry{offset: pos, val: uint32(cv)}
	h.table12[hash12] = entry
	h.table8[hash8] = entry
	h.table5[hash5] = entry

	if trioCandidateMatches(src, pos, candidate12, maxDistance, cv) {
		return candidate12.offset, 12, true
	}
	if trioCandidateMatches(src, pos, candidate8, maxDistance, cv) {
		return candidate8.offset, 8, true
	}
	if trioCandidateMatches(src, pos, candidate5, maxDistance, cv) {
		return candidate5.offset, 5, true
	}
	return 0, 0, false
}

func (h *hTrioQ6) trioProbeTables12_8(src []byte, pos int32, cv uint64, extra uint32, maxDistance int) (candidate int32, hashLength int, found bool) {
	hash12 := h.hash12(cv, extra)
	hash8 := h.hash8(cv)
	candidate12 := h.table12[hash12]
	candidate8 := h.table8[hash8]

	entry := trioTableEntry{offset: pos, val: uint32(cv)}
	h.table12[hash12] = entry
	h.table8[hash8] = entry

	if trioCandidateMatches(src, pos, candidate12, maxDistance, cv) {
		return candidate12.offset, 12, true
	}
	if trioCandidateMatches(src, pos, candidate8, maxDistance, cv) {
		return candidate8.offset, 8, true
	}
	return 0, 0, false
}

func (h *hTrioQ6) trioProbeTables12_8Store5(src []byte, pos int32, cv uint64, extra uint32, maxDistance int) (candidate int32, found bool) {
	hash12 := h.hash12(cv, extra)
	hash8 := h.hash8(cv)
	candidate12 := h.table12[hash12]
	candidate8 := h.table8[hash8]

	entry := trioTableEntry{offset: pos, val: uint32(cv)}
	h.table12[hash12] = entry
	h.table8[hash8] = entry
	h.table5[h.hash5(cv)] = entry

	if trioCandidateMatches(src, pos, candidate12, maxDistance, cv) {
		return candidate12.offset, true
	}
	if trioCandidateMatches(src, pos, candidate8, maxDistance, cv) {
		return candidate8.offset, true
	}
	return 0, false
}

func (h *hTrioQ6) trioFillTablesRange(src []byte, from, to, limit int32) int32 {
	if to > limit {
		to = limit
	}
	for from < to {
		cv := binary.LittleEndian.Uint64(src[from:])
		extra := binary.LittleEndian.Uint32(src[from+8:])
		h.storeTrioEntry(from, cv, extra, true)
		from++
	}
	return from
}

func (h *hTrioQ6) storeTrioEntry(pos int32, cv uint64, extra uint32, store5 bool) {
	entry := trioTableEntry{offset: pos, val: uint32(cv)}
	h.table12[h.hash12(cv, extra)] = entry
	h.table8[h.hash8(cv)] = entry
	if store5 {
		h.table5[h.hash5(cv)] = entry
	}
}

func trioCandidateMatches(src []byte, pos int32, candidate trioTableEntry, maxDistance int, cv uint64) bool {
	return candidate.offset < pos &&
		pos-candidate.offset < int32(maxDistance) &&
		uint32(cv) == candidate.val &&
		binary.LittleEndian.Uint32(src[candidate.offset:]) == uint32(cv)
}

func trioResolvePending(dst []trioMatch, nextEmit int, pending *[3]trioAbsoluteMatch) ([]trioMatch, int) {
	if pending[2] == (trioAbsoluteMatch{}) {
		return dst, nextEmit
	}

	switch {
	case pending[0].start < pending[2].end:
		*pending = [3]trioAbsoluteMatch{pending[0], pending[2], {}}
	case pending[0].start < pending[2].end+4:
		dst, nextEmit = trioEmit(dst, nextEmit, pending[2])
		*pending = [3]trioAbsoluteMatch{pending[0], {}, {}}
	default:
		if pending[2].end > pending[1].start {
			pending[2].end = pending[1].start
		}
		if pending[2].end-pending[2].start >= 4 {
			dst, nextEmit = trioEmit(dst, nextEmit, pending[2])
		}
		pending[2] = trioAbsoluteMatch{}
	}
	return dst, nextEmit
}

func trioEmit(dst []trioMatch, nextEmit int, m trioAbsoluteMatch) ([]trioMatch, int) {
	dst = append(dst, trioMatch{
		unmatched: m.start - nextEmit,
		length:    m.end - m.start,
		distance:  m.start - m.match,
	})
	return dst, m.end
}

func trioExtendMatch(src []byte, start, candidate, minStart int) trioAbsoluteMatch {
	end := start + 4 + matchLen(src[candidate+4:], src[start+4:], len(src)-start-4)
	for start > minStart && candidate > 0 && src[start-1] == src[candidate-1] {
		start--
		candidate--
	}
	return trioAbsoluteMatch{start: start, end: end, match: candidate}
}

func (h *hTrioQ6) hash5(u uint64) uint32 {
	return uint32(((u << 24) * 889523592379) >> (64 - 16))
}

func (h *hTrioQ6) hash8(u uint64) uint32 {
	return uint32((u * 0xcf1bbcdcb7a56463) >> (64 - 17))
}

func (h *hTrioQ6) hash12(u uint64, e uint32) uint32 {
	return uint32((u*0xcf1bbcdcb7a56463 + uint64(e)*(2654435761<<32)) >> (64 - 18))
}
