package tsdb

import (
	"encoding/binary"
	"errors"
	"math"
)

// SnappyDecompress decodes a raw Snappy block (standard Prometheus Remote Write encoding)
// without external dependencies.
func SnappyDecompress(src []byte) ([]byte, error) {
	uLen, n := binary.Uvarint(src)
	if n <= 0 || uLen > 64<<20 {
		return nil, errors.New("snappy: invalid uncompressed length")
	}
	dst := make([]byte, uLen)
	s := n
	d := 0
	for s < len(src) {
		tag := src[s]
		s++
		switch tag & 0x03 {
		case 0: // literal
			length := int(tag>>2) + 1
			if length > 60 {
				extra := length - 60
				if s+extra > len(src) {
					return nil, errors.New("snappy: truncated literal length")
				}
				length = 0
				for i := 0; i < extra; i++ {
					length |= int(src[s+i]) << (8 * i)
				}
				length++
				s += extra
			}
			if s+length > len(src) || d+length > len(dst) {
				return nil, errors.New("snappy: literal out of bounds")
			}
			copy(dst[d:d+length], src[s:s+length])
			s += length
			d += length
		case 1: // copy with 1-byte offset
			if s >= len(src) {
				return nil, errors.New("snappy: truncated copy1")
			}
			length := int((tag>>2)&0x07) + 4
			offset := int(tag&0xe0)<<3 | int(src[s])
			s++
			if offset == 0 || offset > d || d+length > len(dst) {
				return nil, errors.New("snappy: invalid copy1 offset")
			}
			for i := 0; i < length; i++ {
				dst[d+i] = dst[d-offset+i]
			}
			d += length
		case 2: // copy with 2-byte offset
			if s+2 > len(src) {
				return nil, errors.New("snappy: truncated copy2")
			}
			length := int(tag>>2) + 1
			offset := int(binary.LittleEndian.Uint16(src[s : s+2]))
			s += 2
			if offset == 0 || offset > d || d+length > len(dst) {
				return nil, errors.New("snappy: invalid copy2 offset")
			}
			for i := 0; i < length; i++ {
				dst[d+i] = dst[d-offset+i]
			}
			d += length
		case 3: // copy with 4-byte offset
			if s+4 > len(src) {
				return nil, errors.New("snappy: truncated copy4")
			}
			length := int(tag>>2) + 1
			offset := int(binary.LittleEndian.Uint32(src[s : s+4]))
			s += 4
			if offset == 0 || offset > d || d+length > len(dst) {
				return nil, errors.New("snappy: invalid copy4 offset")
			}
			for i := 0; i < length; i++ {
				dst[d+i] = dst[d-offset+i]
			}
			d += length
		}
	}
	if d != len(dst) {
		return nil, errors.New("snappy: length mismatch")
	}
	return dst, nil
}

// SnappyCompressLiteral produces a valid Snappy block (using literal chunks) for tests & clients.
func SnappyCompressLiteral(src []byte) []byte {
	var out []byte
	out = binary.AppendUvarint(out, uint64(len(src)))
	for off := 0; off < len(src); {
		chunk := len(src) - off
		if chunk > 65536 {
			chunk = 65536
		}
		if chunk <= 60 {
			out = append(out, byte((chunk-1)<<2))
		} else if chunk <= 256 {
			out = append(out, byte(60<<2), byte(chunk-1))
		} else {
			out = append(out, byte(61<<2), byte((chunk-1)&0xff), byte(((chunk-1)>>8)&0xff))
		}
		out = append(out, src[off:off+chunk]...)
		off += chunk
	}
	return out
}

func skipPB(raw []byte, wire uint64) (int, error) {
	switch wire {
	case 0:
		_, n := binary.Uvarint(raw)
		if n <= 0 {
			return 0, errors.New("prompb: bad varint")
		}
		return n, nil
	case 1:
		if len(raw) < 8 {
			return 0, errors.New("prompb: truncated fixed64")
		}
		return 8, nil
	case 2:
		l, n := binary.Uvarint(raw)
		if n <= 0 || int(l) > len(raw)-n {
			return 0, errors.New("prompb: truncated bytes")
		}
		return n + int(l), nil
	case 5:
		if len(raw) < 4 {
			return 0, errors.New("prompb: truncated fixed32")
		}
		return 4, nil
	default:
		return 0, errors.New("prompb: unknown wire type")
	}
}

// DecodePrometheusRemoteWrite decodes a Snappy-compressed (or raw protobuf)
// Prometheus prompb.WriteRequest into []WriteSeries.
// Wire schema:
//   WriteRequest { repeated TimeSeries timeseries = 1; }
//   TimeSeries   { repeated Label labels = 1; repeated Sample samples = 2; }
//   Label        { string name = 1; string value = 2; }
//   Sample       { double value = 1; int64 timestamp = 2; }
func DecodePrometheusRemoteWrite(body []byte, snappyCompressed bool) ([]WriteSeries, error) {
	raw := body
	if snappyCompressed {
		var err error
		raw, err = SnappyDecompress(body)
		if err != nil {
			return nil, err
		}
	}
	var out []WriteSeries
	pos := 0
	for pos < len(raw) {
		tag, n := binary.Uvarint(raw[pos:])
		if n <= 0 {
			return nil, errors.New("prompb: invalid write request tag")
		}
		pos += n
		field, wire := tag>>3, tag&7
		if field == 1 && wire == 2 {
			l, ln := binary.Uvarint(raw[pos:])
			if ln <= 0 || pos+ln+int(l) > len(raw) {
				return nil, errors.New("prompb: truncated timeseries")
			}
			pos += ln
			ws, err := decodePromTimeSeries(raw[pos : pos+int(l)])
			if err != nil {
				return nil, err
			}
			if len(ws.Labels) > 0 && len(ws.Samples) > 0 {
				out = append(out, ws)
			}
			pos += int(l)
		} else {
			skip, err := skipPB(raw[pos:], wire)
			if err != nil {
				return nil, err
			}
			pos += skip
		}
	}
	return out, nil
}

func decodePromTimeSeries(raw []byte) (WriteSeries, error) {
	ws := WriteSeries{Labels: make(map[string]string)}
	pos := 0
	for pos < len(raw) {
		tag, n := binary.Uvarint(raw[pos:])
		if n <= 0 {
			return ws, errors.New("prompb: invalid ts tag")
		}
		pos += n
		field, wire := tag>>3, tag&7
		switch {
		case field == 1 && wire == 2: // Label
			l, ln := binary.Uvarint(raw[pos:])
			if ln <= 0 || pos+ln+int(l) > len(raw) {
				return ws, errors.New("prompb: truncated label")
			}
			pos += ln
			k, v, err := decodePromLabel(raw[pos : pos+int(l)])
			if err != nil {
				return ws, err
			}
			ws.Labels[k] = v
			pos += int(l)
		case field == 2 && wire == 2: // Sample
			l, ln := binary.Uvarint(raw[pos:])
			if ln <= 0 || pos+ln+int(l) > len(raw) {
				return ws, errors.New("prompb: truncated sample")
			}
			pos += ln
			sp, err := decodePromSample(raw[pos : pos+int(l)])
			if err != nil {
				return ws, err
			}
			ws.Samples = append(ws.Samples, sp)
			pos += int(l)
		default:
			skip, err := skipPB(raw[pos:], wire)
			if err != nil {
				return ws, err
			}
			pos += skip
		}
	}
	return ws, nil
}

func decodePromLabel(raw []byte) (string, string, error) {
	var k, v string
	pos := 0
	for pos < len(raw) {
		tag, n := binary.Uvarint(raw[pos:])
		if n <= 0 {
			return "", "", errors.New("prompb: bad label tag")
		}
		pos += n
		field, wire := tag>>3, tag&7
		if (field == 1 || field == 2) && wire == 2 {
			l, ln := binary.Uvarint(raw[pos:])
			if ln <= 0 || pos+ln+int(l) > len(raw) {
				return "", "", errors.New("prompb: truncated label string")
			}
			pos += ln
			s := string(raw[pos : pos+int(l)])
			if field == 1 {
				k = s
			} else {
				v = s
			}
			pos += int(l)
		} else {
			skip, err := skipPB(raw[pos:], wire)
			if err != nil {
				return "", "", err
			}
			pos += skip
		}
	}
	return k, v, nil
}

func decodePromSample(raw []byte) (Sample, error) {
	var sp Sample
	pos := 0
	for pos < len(raw) {
		tag, n := binary.Uvarint(raw[pos:])
		if n <= 0 {
			return sp, errors.New("prompb: bad sample tag")
		}
		pos += n
		field, wire := tag>>3, tag&7
		switch {
		case field == 1 && wire == 1: // double value
			if pos+8 > len(raw) {
				return sp, errors.New("prompb: truncated double")
			}
			sp.Value = math.Float64frombits(binary.LittleEndian.Uint64(raw[pos : pos+8]))
			pos += 8
		case field == 2 && wire == 0: // int64 timestamp
			ts, tn := binary.Uvarint(raw[pos:])
			if tn <= 0 {
				return sp, errors.New("prompb: bad ts varint")
			}
			sp.TimestampMS = int64(ts)
			pos += tn
		default:
			skip, err := skipPB(raw[pos:], wire)
			if err != nil {
				return sp, err
			}
			pos += skip
		}
	}
	return sp, nil
}

// EncodePrometheusRemoteWrite encodes []WriteSeries into Snappy-compressed prompb.WriteRequest
// for client SDKs and end-to-end integration tests.
func EncodePrometheusRemoteWrite(series []WriteSeries) []byte {
	var body []byte
	for _, ws := range series {
		var tsBytes []byte
		for k, v := range ws.Labels {
			var lb []byte
			lb = append(lb, (1<<3)|2)
			lb = binary.AppendUvarint(lb, uint64(len(k)))
			lb = append(lb, k...)
			lb = append(lb, (2<<3)|2)
			lb = binary.AppendUvarint(lb, uint64(len(v)))
			lb = append(lb, v...)
			tsBytes = append(tsBytes, (1<<3)|2)
			tsBytes = binary.AppendUvarint(tsBytes, uint64(len(lb)))
			tsBytes = append(tsBytes, lb...)
		}
		for _, sp := range ws.Samples {
			var sb []byte
			sb = append(sb, (1<<3)|1)
			sb = binary.LittleEndian.AppendUint64(sb, math.Float64bits(sp.Value))
			sb = append(sb, (2<<3)|0)
			sb = binary.AppendUvarint(sb, uint64(sp.TimestampMS))
			tsBytes = append(tsBytes, (2<<3)|2)
			tsBytes = binary.AppendUvarint(tsBytes, uint64(len(sb)))
			tsBytes = append(tsBytes, sb...)
		}
		body = append(body, (1<<3)|2)
		body = binary.AppendUvarint(body, uint64(len(tsBytes)))
		body = append(body, tsBytes...)
	}
	return SnappyCompressLiteral(body)
}
