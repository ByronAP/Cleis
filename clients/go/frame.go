package cleis

import (
	"encoding/binary"
	"fmt"
	"io"
)

// Frame constants matching the CleisBin wire protocol.
const (
	frameMagic    = 0xC1E1
	frameVersion  = 0x01
	frameHdrSize  = 20
)

// FrameFlags are bit flags in the CleisBin header.
type FrameFlags byte

const (
	FlagStream   FrameFlags = 0x01
	FlagCompress FrameFlags = 0x02
	FlagTxn      FrameFlags = 0x04
	FlagLast     FrameFlags = 0x08
	FlagSyncAck  FrameFlags = 0x10
)

// Command codes (request direction).
const (
	CmdGet         uint16 = 0x0001
	CmdSet         uint16 = 0x0002
	CmdDelete      uint16 = 0x0003
	CmdExists      uint16 = 0x0004
	CmdMGet        uint16 = 0x0010
	CmdMSet        uint16 = 0x0011
	CmdTxnBegin    uint16 = 0x0020
	CmdTxnCommit   uint16 = 0x0021
	CmdTxnAbort    uint16 = 0x0022
	CmdTxnGet      uint16 = 0x0023
	CmdTxnSet      uint16 = 0x0024
	CmdTxnDelete   uint16 = 0x0025
	CmdTxnExec     uint16 = 0x0026
	CmdQuery       uint16 = 0x0030
	CmdSubscribe   uint16 = 0x0031
	CmdUnsubscribe uint16 = 0x0032
	CmdPing        uint16 = 0x00F0
	CmdInfo        uint16 = 0x00F1
	CmdAuth        uint16 = 0x00F2
	CmdClusterInfo uint16 = 0x00F3
)

// Response codes.
const (
	RespOk             uint16 = 0x0000
	RespNotFound       uint16 = 0x0001
	RespTxnConflict    uint16 = 0x0002
	RespExpired        uint16 = 0x0003
	RespAlreadyExists  uint16 = 0x0004
	RespAuthRequired   uint16 = 0x0010
	RespAuthFailed     uint16 = 0x0011
	RespPermDenied     uint16 = 0x0012
	RespBadRequest     uint16 = 0x0020
	RespSyntaxError    uint16 = 0x0021
	RespServerBusy     uint16 = 0x00FE
	RespInternalError  uint16 = 0x00FF
)

// Frame represents a single CleisBin protocol frame.
type Frame struct {
	CorrelationID uint64
	Flags         FrameFlags
	Code          uint16
	TxnID         *uint64 // nil if not in a transaction
	Payload       []byte
}

// WriteFrame writes a frame to the writer.
func WriteFrame(w io.Writer, f *Frame) error {
	flags := f.Flags
	var body []byte

	if f.TxnID != nil {
		flags |= FlagTxn
		txnBytes := make([]byte, 8)
		binary.LittleEndian.PutUint64(txnBytes, *f.TxnID)
		body = append(txnBytes, f.Payload...)
	} else {
		body = f.Payload
	}

	hdr := make([]byte, frameHdrSize)
	binary.LittleEndian.PutUint16(hdr[0:2], frameMagic)
	hdr[2] = frameVersion
	hdr[3] = byte(flags)
	binary.LittleEndian.PutUint64(hdr[4:12], f.CorrelationID)
	binary.LittleEndian.PutUint16(hdr[12:14], f.Code)
	// hdr[14:16] reserved
	binary.LittleEndian.PutUint32(hdr[16:20], uint32(len(body)))

	if _, err := w.Write(hdr); err != nil {
		return err
	}
	if len(body) > 0 {
		if _, err := w.Write(body); err != nil {
			return err
		}
	}
	return nil
}

// ReadFrame reads a frame from the reader.
func ReadFrame(r io.Reader) (*Frame, error) {
	hdr := make([]byte, frameHdrSize)
	if _, err := io.ReadFull(r, hdr); err != nil {
		return nil, err
	}

	magic := binary.LittleEndian.Uint16(hdr[0:2])
	if magic != frameMagic {
		return nil, fmt.Errorf("bad magic: 0x%04X, expected 0xC1E1", magic)
	}

	version := hdr[2]
	if version != frameVersion {
		return nil, fmt.Errorf("unsupported protocol version: %d", version)
	}

	flags := FrameFlags(hdr[3])
	corrID := binary.LittleEndian.Uint64(hdr[4:12])
	code := binary.LittleEndian.Uint16(hdr[12:14])
	payloadLen := binary.LittleEndian.Uint32(hdr[16:20])

	rawPayload := make([]byte, payloadLen)
	if payloadLen > 0 {
		if _, err := io.ReadFull(r, rawPayload); err != nil {
			return nil, err
		}
	}

	f := &Frame{
		CorrelationID: corrID,
		Flags:         flags,
		Code:          code,
		Payload:       rawPayload,
	}

	// Extract TxnID if TXN flag is set
	if flags&FlagTxn != 0 && len(rawPayload) >= 8 {
		txnID := binary.LittleEndian.Uint64(rawPayload[:8])
		f.TxnID = &txnID
		f.Payload = rawPayload[8:]
	}

	return f, nil
}
