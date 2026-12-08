package discovery

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
)

// Minecraft 26.70 (protocol 2259) wraps discovery messages in a reliable envelope and retransmits it until the
// recipient acknowledges it. Both packets carry header version 1 and, after the header, the recipient network ID,
// a session ID and a sequence number (all non-zero). Layout from BDS 1.26.70.3.

// ReliablePacket (ID 3) carries an inner packet (length, header, body; in practice a MessagePacket).
type ReliablePacket struct {
	RecipientID uint64
	SessionID   uint64
	Sequence    uint64
	// Inner is the inner MessagePacket and InnerSender the sender ID in its header.
	Inner       *MessagePacket
	InnerSender uint64
}

func (*ReliablePacket) ID() uint16 { return IDReliablePacket }

func (pk *ReliablePacket) Read(r io.Reader) error {
	for _, v := range []*uint64{&pk.RecipientID, &pk.SessionID, &pk.Sequence} {
		if err := binary.Read(r, binary.LittleEndian, v); err != nil {
			return fmt.Errorf("read reliable header: %w", err)
		}
	}
	rest, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	if len(rest) < 2 {
		return io.ErrUnexpectedEOF
	}
	buf := bytes.NewBuffer(rest[2:])
	h := &Header{}
	if err := h.Read(buf); err != nil {
		return fmt.Errorf("read inner header: %w", err)
	}
	if h.PacketID != IDMessagePacket {
		return fmt.Errorf("reliable packet carries unsupported packet ID %d", h.PacketID)
	}
	pk.Inner = &MessagePacket{}
	pk.InnerSender = h.SenderID
	return pk.Inner.Read(buf)
}

func (pk *ReliablePacket) Write(w io.Writer) {
	_ = binary.Write(w, binary.LittleEndian, pk.RecipientID)
	_ = binary.Write(w, binary.LittleEndian, pk.SessionID)
	_ = binary.Write(w, binary.LittleEndian, pk.Sequence)
	inner := &bytes.Buffer{}
	(&Header{PacketID: IDMessagePacket, SenderID: pk.InnerSender, Version: 1}).Write(inner)
	pk.Inner.Write(inner)
	_ = binary.Write(w, binary.LittleEndian, uint16(inner.Len()+2))
	_, _ = w.Write(inner.Bytes())
}

// AckPacket (ID 4) acknowledges the ReliablePacket with the same recipient, session and sequence.
type AckPacket struct {
	RecipientID uint64
	SessionID   uint64
	Sequence    uint64
}

func (*AckPacket) ID() uint16 { return IDAckPacket }

func (pk *AckPacket) Read(r io.Reader) error {
	for _, v := range []*uint64{&pk.RecipientID, &pk.SessionID, &pk.Sequence} {
		if err := binary.Read(r, binary.LittleEndian, v); err != nil {
			return fmt.Errorf("read ack: %w", err)
		}
	}
	return nil
}

func (pk *AckPacket) Write(w io.Writer) {
	_ = binary.Write(w, binary.LittleEndian, pk.RecipientID)
	_ = binary.Write(w, binary.LittleEndian, pk.SessionID)
	_ = binary.Write(w, binary.LittleEndian, pk.Sequence)
}
