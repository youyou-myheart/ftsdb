package tsdb

import (
	"bytes"
	"compress/zlib"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"math/bits"
	"sort"

	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

const (
	blockMagic   = "FTS1"
	blockMagicV2 = "FTS2"
	walMagicTS   = "TSW1"
)

// SeriesData holds one metric series and its sorted (timestamp_ms, value) samples.
type SeriesData struct {
	Labels  map[string]string `json:"labels"`
	Samples []Sample          `json:"samples"`
}

// --- Bit-level Gorilla stream writer / reader ---

type bitWriter struct {
	buf   []byte
	cur   byte
	nbits uint8
}

func (w *bitWriter) writeBit(bit uint8) {
	w.cur = (w.cur << 1) | (bit & 1)
	w.nbits++
	if w.nbits == 8 {
		w.buf = append(w.buf, w.cur)
		w.cur = 0
		w.nbits = 0
	}
}

func (w *bitWriter) writeBits(val uint64, n int) {
	for i := n - 1; i >= 0; i-- {
		w.writeBit(uint8((val >> uint(i)) & 1))
	}
}

func (w *bitWriter) bytes() []byte {
	if w.nbits > 0 {
		w.buf = append(w.buf, w.cur<<(8-w.nbits))
		w.cur = 0
		w.nbits = 0
	}
	return w.buf
}

type bitReader struct {
	buf   []byte
	pos   int
	cur   byte
	nbits uint8
}

func (r *bitReader) readBit() (uint8, error) {
	if r.nbits == 0 {
		if r.pos >= len(r.buf) {
			return 0, io.ErrUnexpectedEOF
		}
		r.cur = r.buf[r.pos]
		r.pos++
		r.nbits = 8
	}
	bit := (r.cur >> 7) & 1
	r.cur <<= 1
	r.nbits--
	return bit, nil
}

func (r *bitReader) readBits(n int) (uint64, error) {
	var v uint64
	for i := 0; i < n; i++ {
		b, err := r.readBit()
		if err != nil {
			return 0, err
		}
		v = (v << 1) | uint64(b)
	}
	return v, nil
}

// encodeGorillaSamples packs sorted Samples using IEEE-754 Gorilla bit-packing
// (delta-of-delta timestamps + leading/trailing-zero XOR float64 values).
func encodeGorillaSamples(samples []Sample) []byte {
	var bw bitWriter
	bw.writeBits(uint64(len(samples)), 32)
	if len(samples) == 0 {
		return bw.bytes()
	}

	// Sample 0: raw 64-bit timestamp & raw 64-bit float value
	bw.writeBits(uint64(samples[0].TimestampMS), 64)
	prevTS := samples[0].TimestampMS
	prevVal := math.Float64bits(samples[0].Value)
	bw.writeBits(prevVal, 64)

	var prevDelta int64
	prevLead := uint8(0xff)
	prevTrail := uint8(0)

	for i := 1; i < len(samples); i++ {
		sp := samples[i]
		// 1. Delta-of-delta timestamp bit-packing
		delta := sp.TimestampMS - prevTS
		if i == 1 {
			bw.writeBits(uint64(delta), 64)
		} else {
			dod := delta - prevDelta
			switch {
			case dod == 0:
				bw.writeBit(0)
			case dod >= -63 && dod <= 64:
				bw.writeBits(0b10, 2)
				bw.writeBits(uint64(dod+63), 7)
			case dod >= -255 && dod <= 256:
				bw.writeBits(0b110, 3)
				bw.writeBits(uint64(dod+255), 9)
			case dod >= -2047 && dod <= 2048:
				bw.writeBits(0b1110, 4)
				bw.writeBits(uint64(dod+2047), 12)
			default:
				bw.writeBits(0b1111, 4)
				bw.writeBits(uint64(dod), 64)
			}
		}
		prevTS = sp.TimestampMS
		prevDelta = delta

		// 2. Gorilla float64 XOR bit-packing
		curVal := math.Float64bits(sp.Value)
		xor := curVal ^ prevVal
		if xor == 0 {
			bw.writeBit(0)
		} else {
			bw.writeBit(1)
			lead := uint8(bits.LeadingZeros64(xor))
			if lead > 31 {
				lead = 31
			}
			trail := uint8(bits.TrailingZeros64(xor))
			if prevLead != 0xff && lead >= prevLead && trail >= prevTrail {
				bw.writeBit(0)
				sigBits := int(64 - prevLead - prevTrail)
				bw.writeBits(xor>>prevTrail, sigBits)
			} else {
				bw.writeBit(1)
				sigBits := int(64 - lead - trail)
				bw.writeBits(uint64(lead), 5)
				bw.writeBits(uint64(sigBits-1), 6)
				bw.writeBits(xor>>trail, sigBits)
				prevLead = lead
				prevTrail = trail
			}
		}
		prevVal = curVal
	}
	return bw.bytes()
}

func decodeGorillaSamples(raw []byte) ([]Sample, error) {
	br := &bitReader{buf: raw}
	n, err := br.readBits(32)
	if err != nil {
		return nil, err
	}
	if n == 0 {
		return nil, nil
	}
	if n > 1<<24 {
		return nil, errors.New("tsdb: corrupt gorilla sample count")
	}
	out := make([]Sample, n)

	ts0, err := br.readBits(64)
	if err != nil {
		return nil, err
	}
	val0, err := br.readBits(64)
	if err != nil {
		return nil, err
	}
	prevTS := int64(ts0)
	prevVal := val0
	out[0] = Sample{TimestampMS: prevTS, Value: math.Float64frombits(prevVal)}

	var prevDelta int64
	var prevLead, prevTrail uint8

	for i := uint64(1); i < n; i++ {
		if i == 1 {
			d, err := br.readBits(64)
			if err != nil {
				return nil, err
			}
			prevDelta = int64(d)
			prevTS += prevDelta
		} else {
			b0, err := br.readBit()
			if err != nil {
				return nil, err
			}
			var dod int64
			if b0 == 1 {
				b1, err := br.readBit()
				if err != nil {
					return nil, err
				}
				if b1 == 0 {
					v, err := br.readBits(7)
					if err != nil {
						return nil, err
					}
					dod = int64(v) - 63
				} else {
					b2, err := br.readBit()
					if err != nil {
						return nil, err
					}
					if b2 == 0 {
						v, err := br.readBits(9)
						if err != nil {
							return nil, err
						}
						dod = int64(v) - 255
					} else {
						b3, err := br.readBit()
						if err != nil {
							return nil, err
						}
						if b3 == 0 {
							v, err := br.readBits(12)
							if err != nil {
								return nil, err
							}
							dod = int64(v) - 2047
						} else {
							v, err := br.readBits(64)
							if err != nil {
								return nil, err
							}
							dod = int64(v)
						}
					}
				}
			}
			delta := prevDelta + dod
			prevTS += delta
			prevDelta = delta
		}

		cb, err := br.readBit()
		if err != nil {
			return nil, err
		}
		if cb == 1 {
			useNew, err := br.readBit()
			if err != nil {
				return nil, err
			}
			if useNew == 1 {
				lead, err := br.readBits(5)
				if err != nil {
					return nil, err
				}
				sigMinus1, err := br.readBits(6)
				if err != nil {
					return nil, err
				}
				sigBits := int(sigMinus1) + 1
				prevLead = uint8(lead)
				prevTrail = uint8(64 - int(prevLead) - sigBits)
			}
			sigBits := int(64 - prevLead - prevTrail)
			bitsVal, err := br.readBits(sigBits)
			if err != nil {
				return nil, err
			}
			prevVal ^= bitsVal << prevTrail
		}
		out[i] = Sample{TimestampMS: prevTS, Value: math.Float64frombits(prevVal)}
	}
	return out, nil
}

// SeriesDirEntry maps one series' labels to its Gorilla-compressed byte slice inside an FTS2 Block.
type SeriesDirEntry struct {
	Labels     map[string]string
	ByteOffset uint32
	ByteLength uint32
}

// EncodeBlock packs time series into the FTS2 format:
//   "FTS2"(4B) | [Gorilla-encoded series chunks...] | [Label+Offset Directory] | dirOffset(4B) | "FTS2"(4B)
// This achieves true Gorilla bit-level compression AND enables on-demand Range-Read of only matched series!
func EncodeBlock(series []SeriesData) ([]byte, error) {
	var out bytes.Buffer
	out.WriteString(blockMagicV2)

	dir := make([]SeriesDirEntry, len(series))
	for i, s := range series {
		gBytes := encodeGorillaSamples(s.Samples)
		dir[i] = SeriesDirEntry{
			Labels:     s.Labels,
			ByteOffset: uint32(out.Len()),
			ByteLength: uint32(len(gBytes)),
		}
		out.Write(gBytes)
	}

	dirOff := uint32(out.Len())
	var scratch [binary.MaxVarintLen64]byte
	putUV := func(v uint64) {
		n := binary.PutUvarint(scratch[:], v)
		out.Write(scratch[:n])
	}
	putUV(uint64(len(dir)))
	for _, de := range dir {
		keys := make([]string, 0, len(de.Labels))
		for k := range de.Labels {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		putUV(uint64(len(keys)))
		for _, k := range keys {
			v := de.Labels[k]
			putUV(uint64(len(k)))
			out.WriteString(k)
			putUV(uint64(len(v)))
			out.WriteString(v)
		}
		putUV(uint64(de.ByteOffset))
		putUV(uint64(de.ByteLength))
	}
	binary.LittleEndian.PutUint32(scratch[:4], dirOff)
	out.Write(scratch[:4])
	out.WriteString(blockMagicV2)
	return out.Bytes(), nil
}

func parseFTS2Dir(raw []byte) ([]SeriesDirEntry, error) {
	r := bytes.NewReader(raw)
	readStr := func() (string, error) {
		n, err := binary.ReadUvarint(r)
		if err != nil {
			return "", err
		}
		buf := make([]byte, n)
		if _, err := io.ReadFull(r, buf); err != nil {
			return "", err
		}
		return string(buf), nil
	}
	numSeries, err := binary.ReadUvarint(r)
	if err != nil {
		return nil, err
	}
	out := make([]SeriesDirEntry, numSeries)
	for i := uint64(0); i < numSeries; i++ {
		nl, err := binary.ReadUvarint(r)
		if err != nil {
			return nil, err
		}
		labels := make(map[string]string, nl)
		for j := uint64(0); j < nl; j++ {
			k, err := readStr()
			if err != nil {
				return nil, err
			}
			v, err := readStr()
			if err != nil {
				return nil, err
			}
			labels[k] = v
		}
		off, err := binary.ReadUvarint(r)
		if err != nil {
			return nil, err
		}
		length, err := binary.ReadUvarint(r)
		if err != nil {
			return nil, err
		}
		out[i] = SeriesDirEntry{Labels: labels, ByteOffset: uint32(off), ByteLength: uint32(length)}
	}
	return out, nil
}

// DecodeBlock decodes either FTS2 (Gorilla + directory) or legacy FTS1 (zlib) Block Blobs.
func DecodeBlock(data []byte) ([]SeriesData, error) {
	if len(data) >= 12 && string(data[:4]) == blockMagicV2 && string(data[len(data)-4:]) == blockMagicV2 {
		dirOff := binary.LittleEndian.Uint32(data[len(data)-8 : len(data)-4])
		if int(dirOff) < 4 || int(dirOff) >= len(data)-8 {
			return nil, errors.New("tsdb: corrupt FTS2 directory offset")
		}
		dir, err := parseFTS2Dir(data[dirOff : len(data)-8])
		if err != nil {
			return nil, err
		}
		out := make([]SeriesData, len(dir))
		for i, de := range dir {
			end := uint64(de.ByteOffset) + uint64(de.ByteLength)
			if end > uint64(dirOff) {
				return nil, errors.New("tsdb: corrupt FTS2 series bounds")
			}
			samples, err := decodeGorillaSamples(data[de.ByteOffset:end])
			if err != nil {
				return nil, err
			}
			out[i] = SeriesData{Labels: de.Labels, Samples: samples}
		}
		return out, nil
	}
	return decodeBlockFTS1(data)
}

// ReadBlockSeriesRange selectively reads ONLY the label directory + Gorilla sample bytes
// of series matching matchers from an FTS2 Cold EC Blob using ReadBlobRange.
func ReadBlockSeriesRange(ctx context.Context, backend storage.Backend, tier storage.Tier, seqID, blobLen uint64, matchers []LabelMatcher) ([]SeriesData, bool, error) {
	if blobLen < 16 {
		return nil, false, nil
	}
	footer, err := backend.ReadBlobRange(ctx, tier, seqID, blobLen-8, 8)
	if err != nil || len(footer) != 8 || string(footer[4:8]) != blockMagicV2 {
		return nil, false, err
	}
	dirOff := uint64(binary.LittleEndian.Uint32(footer[0:4]))
	if dirOff < 4 || dirOff >= blobLen-8 {
		return nil, false, errors.New("tsdb: corrupt FTS2 footer")
	}
	dirBytes, err := backend.ReadBlobRange(ctx, tier, seqID, dirOff, (blobLen-8)-dirOff)
	if err != nil {
		return nil, false, err
	}
	dir, err := parseFTS2Dir(dirBytes)
	if err != nil {
		return nil, false, err
	}
	var out []SeriesData
	for _, de := range dir {
		if !matchAll(de.Labels, matchers) {
			continue
		}
		rawSamples, err := backend.ReadBlobRange(ctx, tier, seqID, uint64(de.ByteOffset), uint64(de.ByteLength))
		if err != nil {
			return nil, false, err
		}
		samples, err := decodeGorillaSamples(rawSamples)
		if err != nil {
			return nil, false, err
		}
		out = append(out, SeriesData{Labels: de.Labels, Samples: samples})
	}
	return out, true, nil
}

func decodeBlockFTS1(data []byte) ([]SeriesData, error) {
	if len(data) < 4 || string(data[:4]) != blockMagic {
		return nil, errors.New("tsdb: invalid FTS1/FTS2 block magic")
	}
	zr, err := zlib.NewReader(bytes.NewReader(data[4:]))
	if err != nil {
		return nil, err
	}
	defer zr.Close()
	raw, err := io.ReadAll(zr)
	if err != nil {
		return nil, err
	}
	r := bytes.NewReader(raw)
	readStr := func() (string, error) {
		n, err := binary.ReadUvarint(r)
		if err != nil {
			return "", err
		}
		buf := make([]byte, n)
		if _, err := io.ReadFull(r, buf); err != nil {
			return "", err
		}
		return string(buf), nil
	}

	numSeries, err := binary.ReadUvarint(r)
	if err != nil {
		return nil, err
	}
	out := make([]SeriesData, 0, numSeries)
	for i := uint64(0); i < numSeries; i++ {
		numLabels, err := binary.ReadUvarint(r)
		if err != nil {
			return nil, err
		}
		labels := make(map[string]string, numLabels)
		for j := uint64(0); j < numLabels; j++ {
			k, err := readStr()
			if err != nil {
				return nil, err
			}
			v, err := readStr()
			if err != nil {
				return nil, err
			}
			labels[k] = v
		}
		numSamples, err := binary.ReadUvarint(r)
		if err != nil {
			return nil, err
		}
		samples := make([]Sample, numSamples)
		var prevTS, prevDelta int64
		var prevValBits uint64
		for j := uint64(0); j < numSamples; j++ {
			if j == 0 {
				ts, err := binary.ReadVarint(r)
				if err != nil {
					return nil, err
				}
				prevTS = ts
			} else {
				dod, err := binary.ReadVarint(r)
				if err != nil {
					return nil, err
				}
				delta := prevDelta + dod
				prevTS += delta
				prevDelta = delta
			}
			xor, err := binary.ReadUvarint(r)
			if err != nil {
				return nil, err
			}
			bits := prevValBits ^ xor
			prevValBits = bits
			samples[j] = Sample{
				TimestampMS: prevTS,
				Value:       math.Float64frombits(bits),
			}
		}
		out = append(out, SeriesData{Labels: labels, Samples: samples})
	}
	return out, nil
}

// --- Zero-reflection binary WAL encoding (TSW1) for hot ingestion path ---

func EncodeWriteWAL(series []WriteSeries) []byte {
	size := 8
	for _, ws := range series {
		size += 6 + len(ws.Samples)*16
		for k, v := range ws.Labels {
			size += 4 + len(k) + len(v)
		}
	}
	buf := make([]byte, 0, size)
	buf = append(buf, walMagicTS...)
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(series)))
	for _, ws := range series {
		buf = binary.LittleEndian.AppendUint16(buf, uint16(len(ws.Labels)))
		for k, v := range ws.Labels {
			buf = binary.LittleEndian.AppendUint16(buf, uint16(len(k)))
			buf = append(buf, k...)
			buf = binary.LittleEndian.AppendUint16(buf, uint16(len(v)))
			buf = append(buf, v...)
		}
		buf = binary.LittleEndian.AppendUint32(buf, uint32(len(ws.Samples)))
		for _, sp := range ws.Samples {
			buf = binary.LittleEndian.AppendUint64(buf, uint64(sp.TimestampMS))
			buf = binary.LittleEndian.AppendUint64(buf, math.Float64bits(sp.Value))
		}
	}
	return buf
}

func DecodeWriteWAL(raw []byte) ([]WriteSeries, error) {
	if len(raw) < 8 || string(raw[:4]) != walMagicTS {
		return nil, errors.New("tsdb: invalid TSW1 WAL magic")
	}
	n := int(binary.LittleEndian.Uint32(raw[4:8]))
	out := make([]WriteSeries, n)
	pos := 8
	for i := 0; i < n; i++ {
		if pos+2 > len(raw) {
			return nil, io.ErrUnexpectedEOF
		}
		nl := int(binary.LittleEndian.Uint16(raw[pos : pos+2]))
		pos += 2
		labels := make(map[string]string, nl)
		for j := 0; j < nl; j++ {
			if pos+2 > len(raw) {
				return nil, io.ErrUnexpectedEOF
			}
			kl := int(binary.LittleEndian.Uint16(raw[pos : pos+2]))
			pos += 2
			if pos+kl+2 > len(raw) {
				return nil, io.ErrUnexpectedEOF
			}
			k := string(raw[pos : pos+kl])
			pos += kl
			vl := int(binary.LittleEndian.Uint16(raw[pos : pos+2]))
			pos += 2
			if pos+vl > len(raw) {
				return nil, io.ErrUnexpectedEOF
			}
			v := string(raw[pos : pos+vl])
			pos += vl
			labels[k] = v
		}
		if pos+4 > len(raw) {
			return nil, io.ErrUnexpectedEOF
		}
		ns := int(binary.LittleEndian.Uint32(raw[pos : pos+4]))
		pos += 4
		if pos+ns*16 > len(raw) {
			return nil, io.ErrUnexpectedEOF
		}
		samples := make([]Sample, ns)
		for j := 0; j < ns; j++ {
			ts := int64(binary.LittleEndian.Uint64(raw[pos : pos+8]))
			val := math.Float64frombits(binary.LittleEndian.Uint64(raw[pos+8 : pos+16]))
			pos += 16
			samples[j] = Sample{TimestampMS: ts, Value: val}
		}
		out[i] = WriteSeries{Labels: labels, Samples: samples}
	}
	return out, nil
}
