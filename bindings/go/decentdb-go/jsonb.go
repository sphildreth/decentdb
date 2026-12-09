package decentdb

import (
	"encoding/binary"
	"encoding/json"
	"math"
	"strconv"
	"strings"
)

// jsonbTextIfEncoded recognizes DecentDB's canonical binary JSONB payload and
// renders it as canonical JSON text. Non-JSONB blobs are left untouched.
func jsonbTextIfEncoded(data []byte) (string, bool) {
	if len(data) < 5 || (data[0] != 6 && data[0] != 7) {
		return "", false
	}
	var builder strings.Builder
	offset := 0
	if !appendJSONB(&builder, data, &offset) || offset != len(data) {
		return "", false
	}
	return builder.String(), true
}

func appendJSONB(out *strings.Builder, data []byte, offset *int) bool {
	if *offset >= len(data) {
		return false
	}
	tag := data[*offset]
	*offset++
	switch tag {
	case 0:
		out.WriteString("null")
	case 1:
		out.WriteString("false")
	case 2:
		out.WriteString("true")
	case 3:
		if *offset+8 > len(data) {
			return false
		}
		value := int64(binary.LittleEndian.Uint64(data[*offset:]))
		*offset += 8
		out.WriteString(strconv.FormatInt(value, 10))
	case 4:
		if *offset+8 > len(data) {
			return false
		}
		value := math.Float64frombits(binary.LittleEndian.Uint64(data[*offset:]))
		*offset += 8
		if math.IsNaN(value) || math.IsInf(value, 0) {
			return false
		}
		out.WriteString(strconv.FormatFloat(value, 'g', -1, 64))
	case 5:
		text, ok := readJSONBString(data, offset)
		if !ok {
			return false
		}
		encoded, _ := json.Marshal(text)
		out.Write(encoded)
	case 6:
		if *offset+4 > len(data) {
			return false
		}
		count := int(binary.LittleEndian.Uint32(data[*offset:]))
		*offset += 4
		out.WriteByte('[')
		for index := 0; index < count; index++ {
			if index > 0 {
				out.WriteByte(',')
			}
			if !appendJSONB(out, data, offset) {
				return false
			}
		}
		out.WriteByte(']')
	case 7:
		if *offset+4 > len(data) {
			return false
		}
		count := int(binary.LittleEndian.Uint32(data[*offset:]))
		*offset += 4
		out.WriteByte('{')
		for index := 0; index < count; index++ {
			if index > 0 {
				out.WriteByte(',')
			}
			key, ok := readJSONBString(data, offset)
			if !ok {
				return false
			}
			encoded, _ := json.Marshal(key)
			out.Write(encoded)
			out.WriteByte(':')
			if !appendJSONB(out, data, offset) {
				return false
			}
		}
		out.WriteByte('}')
	default:
		return false
	}
	return true
}

func readJSONBString(data []byte, offset *int) (string, bool) {
	if *offset+4 > len(data) {
		return "", false
	}
	length := int(binary.LittleEndian.Uint32(data[*offset:]))
	*offset += 4
	if length < 0 || *offset+length > len(data) {
		return "", false
	}
	value := string(data[*offset : *offset+length])
	*offset += length
	return value, true
}
