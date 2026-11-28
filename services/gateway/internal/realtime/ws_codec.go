package realtime

import (
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"io"
	"strings"
)

const (
	rfc6455GUID     = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
	maxPayloadBytes = 64 * 1024

	opContinuation byte = 0x0
	opText         byte = 0x1
	opBinary       byte = 0x2
	opClose        byte = 0x8
	opPing         byte = 0x9
	opPong         byte = 0xA

	closeNormal          uint16 = 1000
	closeProtocolError   uint16 = 1002
	closeUnsupportedData uint16 = 1003
	closeMessageTooBig   uint16 = 1009
)

var (
	errWSProtocolError   = errors.New("websocket protocol error")
	errWSPayloadTooLarge = errors.New("websocket payload exceeds max size")
)

func computeWebSocketAccept(key string) string {
	h := sha1.New()
	_, _ = io.WriteString(h, strings.TrimSpace(key))
	_, _ = io.WriteString(h, rfc6455GUID)
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

func headerContainsToken(values []string, target string) bool {
	for _, v := range values {
		for _, part := range strings.Split(v, ",") {
			if strings.EqualFold(strings.TrimSpace(part), target) {
				return true
			}
		}
	}
	return false
}

func readWSFrame(r io.Reader, requireMasked bool, maxPayload int) (fin bool, opcode byte, payload []byte, err error) {
	var hdr [2]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return false, 0, nil, err
	}

	fin = (hdr[0] & 0x80) != 0
	rsv := hdr[0] & 0x70
	if rsv != 0 {
		return false, 0, nil, errWSProtocolError
	}
	opcode = hdr[0] & 0x0F
	masked := (hdr[1] & 0x80) != 0
	if requireMasked && !masked {
		return false, 0, nil, errWSProtocolError
	}

	isControl := opcode >= 0x8
	if isControl && !fin {
		return false, 0, nil, errWSProtocolError
	}

	payloadLen := uint64(hdr[1] & 0x7F)
	switch payloadLen {
	case 126:
		var ext [2]byte
		if _, err := io.ReadFull(r, ext[:]); err != nil {
			return false, 0, nil, err
		}
		payloadLen = uint64(binary.BigEndian.Uint16(ext[:]))
	case 127:
		var ext [8]byte
		if _, err := io.ReadFull(r, ext[:]); err != nil {
			return false, 0, nil, err
		}
		payloadLen = binary.BigEndian.Uint64(ext[:])
		if payloadLen&(1<<63) != 0 {
			return false, 0, nil, errWSProtocolError
		}
	}

	if isControl && payloadLen > 125 {
		return false, 0, nil, errWSProtocolError
	}
	if payloadLen > uint64(maxPayload) {
		return false, 0, nil, errWSPayloadTooLarge
	}

	var maskKey [4]byte
	if masked {
		if _, err := io.ReadFull(r, maskKey[:]); err != nil {
			return false, 0, nil, err
		}
	}

	payload = make([]byte, int(payloadLen))
	if payloadLen > 0 {
		if _, err := io.ReadFull(r, payload); err != nil {
			return false, 0, nil, err
		}
		if masked {
			for i := range payload {
				payload[i] ^= maskKey[i%4]
			}
		}
	}

	return fin, opcode, payload, nil
}

// readWSMessage reads a complete (possibly fragmented) RFC 6455 data or control message,
// invoking onControl for any control frame (including those interleaved between fragments).
func readWSMessage(r io.Reader, requireMasked bool, maxPayload int, onControl func(opcode byte, payload []byte) error) (byte, []byte, error) {
	var (
		inFrag   bool
		msgOp    byte
		combined []byte
	)

	for {
		fin, op, payload, err := readWSFrame(r, requireMasked, maxPayload)
		if err != nil {
			return 0, nil, err
		}

		if op >= 0x8 {
			switch op {
			case opClose, opPing, opPong:
			default:
				return 0, nil, errWSProtocolError
			}
			if onControl != nil {
				if err := onControl(op, payload); err != nil {
					return 0, nil, err
				}
			}
			if !inFrag {
				return op, payload, nil
			}
			continue
		}

		switch op {
		case opContinuation:
			if !inFrag {
				return 0, nil, errWSProtocolError
			}
			if len(combined)+len(payload) > maxPayload {
				return 0, nil, errWSPayloadTooLarge
			}
			combined = append(combined, payload...)
			if fin {
				return msgOp, combined, nil
			}
		case opText, opBinary:
			if inFrag {
				return 0, nil, errWSProtocolError
			}
			if fin {
				return op, payload, nil
			}
			inFrag = true
			msgOp = op
			combined = append(combined[:0], payload...)
		default:
			return 0, nil, errWSProtocolError
		}
	}
}

func buildWSFrame(opcode byte, payload []byte, maskKey *[4]byte) []byte {
	n := len(payload)
	var hdrLen int
	switch {
	case n <= 125:
		hdrLen = 2
	case n <= 65535:
		hdrLen = 4
	default:
		hdrLen = 10
	}
	if maskKey != nil {
		hdrLen += 4
	}

	frame := make([]byte, hdrLen+n)
	frame[0] = 0x80 | (opcode & 0x0F)

	var maskBit byte
	if maskKey != nil {
		maskBit = 0x80
	}

	offset := 2
	switch {
	case n <= 125:
		frame[1] = maskBit | byte(n)
	case n <= 65535:
		frame[1] = maskBit | 126
		binary.BigEndian.PutUint16(frame[2:4], uint16(n))
		offset = 4
	default:
		frame[1] = maskBit | 127
		binary.BigEndian.PutUint64(frame[2:10], uint64(n))
		offset = 10
	}

	if maskKey != nil {
		copy(frame[offset:offset+4], maskKey[:])
		offset += 4
		for i := 0; i < n; i++ {
			frame[offset+i] = payload[i] ^ maskKey[i%4]
		}
	} else if n > 0 {
		copy(frame[offset:], payload)
	}
	return frame
}

func writeWSFrame(w io.Writer, opcode byte, payload []byte) error {
	frame := buildWSFrame(opcode, payload, nil)
	_, err := w.Write(frame)
	return err
}

func writeWSCloseFrame(w io.Writer, code uint16, reason string) error {
	if len(reason) > 123 {
		reason = reason[:123]
	}
	payload := make([]byte, 2+len(reason))
	binary.BigEndian.PutUint16(payload[:2], code)
	copy(payload[2:], reason)
	return writeWSFrame(w, opClose, payload)
}
