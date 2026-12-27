package tsdb

import (
	"bytes"
	"compress/zlib"
	"encoding/binary"
	"errors"
	"io"
	"math"
)

const blockMagic = "FTS1"

// SeriesData holds one metric series and its sorted (timestamp_ms, value) samples.
type SeriesData struct {
	Labels  map[string]string `json:"labels"`
	Samples []Sample          `json:"samples"`
}

// EncodeBlock packs a batch of time series using delta-of-delta varint timestamps,
// XOR float64 values, and zlib compression into a compact immutable FTS1 Block Blob.
func EncodeBlock(series []SeriesData) ([]byte, error) {
	var raw bytes.Buffer
	var scratch [binary.MaxVarintLen64]byte

	putUVarint := func(v uint64) {
		n := binary.PutUvarint(scratch[:], v)
		raw.Write(scratch[:n])
	}
	putVarint := func(v int64) {
		n := binary.PutVarint(scratch[:], v)
		raw.Write(scratch[:n])
	}
	putStr := func(s string) {
		putUVarint(uint64(len(s)))
		raw.WriteString(s)
	}

	putUVarint(uint64(len(series)))
	for _, s := range series {
		putUVarint(uint64(len(s.Labels)))
		for k, v := range s.Labels {
			putStr(k)
			putStr(v)
		}
		putUVarint(uint64(len(s.Samples)))
		var prevTS, prevDelta int64
		var prevValBits uint64
		for i, sp := range s.Samples {
			if i == 0 {
				putVarint(sp.TimestampMS)
				prevTS = sp.TimestampMS
			} else {
				delta := sp.TimestampMS - prevTS
				dod := delta - prevDelta
				putVarint(dod)
				prevTS = sp.TimestampMS
				prevDelta = delta
			}
			bits := math.Float64bits(sp.Value)
			xor := bits ^ prevValBits
			putUVarint(xor)
			prevValBits = bits
		}
	}

	var out bytes.Buffer
	out.WriteString(blockMagic)
	zw := zlib.NewWriter(&out)
	if _, err := zw.Write(raw.Bytes()); err != nil {
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

// DecodeBlock decodes an FTS1 immutable Block Blob back into SeriesData.
func DecodeBlock(data []byte) ([]SeriesData, error) {
	if len(data) < 4 || string(data[:4]) != blockMagic {
		return nil, errors.New("tsdb: invalid FTS1 block magic")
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
