package discovery

import (
	"net"
	"strconv"
	"time"

	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"github.com/df-mc/go-nethernet"
	"testing"
)

// vanillaReliable builds a type 3 payload the way Minecraft 26.70 writes it: a 44-byte header (length, ID 3,
// sender, version 1, recipient, session, sequence), then the inner packet (length, ID 2, sender, version 1,
// recipient, uint32 data length, data).
func vanillaReliable(sender, recipient, session, seq uint64, data string) []byte {
	inner := &bytes.Buffer{}
	_ = binary.Write(inner, binary.LittleEndian, IDMessagePacket)
	for _, v := range []uint64{sender, 1, recipient} {
		_ = binary.Write(inner, binary.LittleEndian, v)
	}
	_ = binary.Write(inner, binary.LittleEndian, uint32(len(data)))
	inner.WriteString(data)

	b := &bytes.Buffer{}
	_ = binary.Write(b, binary.LittleEndian, IDReliablePacket)
	for _, v := range []uint64{sender, 1, recipient, session, seq} {
		_ = binary.Write(b, binary.LittleEndian, v)
	}
	_ = binary.Write(b, binary.LittleEndian, uint16(inner.Len()+2))
	b.Write(inner.Bytes())
	return append(binary.LittleEndian.AppendUint16(nil, uint16(b.Len()+2)), b.Bytes()...)
}

func sealed(payload []byte) []byte {
	return append(checksum(payload), encrypt(payload)...)
}

func TestUnmarshalVanillaReliable(t *testing.T) {
	const data = "CONNECTREQUEST 1 v=0\r\n"
	pk, sender, err := Unmarshal(sealed(vanillaReliable(7, 9, 0x6a71102fa9f5a92, 4, data)))
	if err != nil {
		t.Fatal(err)
	}
	r, ok := pk.(*ReliablePacket)
	if !ok {
		t.Fatalf("got %T", pk)
	}
	if sender != 7 || r.RecipientID != 9 || r.SessionID != 0x6a71102fa9f5a92 || r.Sequence != 4 || r.InnerSender != 7 {
		t.Fatalf("header: sender=%d %+v", sender, r)
	}
	if r.Inner.RecipientID != 9 || r.Inner.Data != data {
		t.Fatalf("inner: %+v", r.Inner)
	}
}

// TestMarshalReliableMatchesVanilla pins the bytes BDS 26.70 accepts: version 1 in both headers and a declared
// length equal to the payload length.
func TestMarshalReliableMatchesVanilla(t *testing.T) {
	const data = "CONNECTRESPONSE 1 v=0\r\n"
	want := vanillaReliable(7, 9, 5, 1, data)
	got, err := decrypt(Marshal(&ReliablePacket{RecipientID: 9, SessionID: 5, Sequence: 1,
		Inner: &MessagePacket{RecipientID: 9, Data: data}, InnerSender: 7}, 7)[32:])
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("got  %x\nwant %x", got, want)
	}
}

// TestAckIs44Bytes: BDS only accepts an ACK whose payload is exactly 44 bytes with version 1.
func TestAckIs44Bytes(t *testing.T) {
	b, err := decrypt(Marshal(&AckPacket{RecipientID: 9, SessionID: 5, Sequence: 3}, 7)[32:])
	if err != nil {
		t.Fatal(err)
	}
	if len(b) != 44 || binary.LittleEndian.Uint16(b) != 44 || binary.LittleEndian.Uint16(b[2:]) != IDAckPacket ||
		binary.LittleEndian.Uint64(b[12:]) != 1 {
		t.Fatalf("ack payload %x", b)
	}
	pk, _, err := Unmarshal(sealed(b))
	if err != nil {
		t.Fatal(err)
	}
	if a := pk.(*AckPacket); a.RecipientID != 9 || a.SessionID != 5 || a.Sequence != 3 {
		t.Fatalf("ack %+v", a)
	}
}

func checksum(payload []byte) []byte {
	h := hmac.New(sha256.New, key[:])
	h.Write(payload)
	return h.Sum(nil)
}

// TestListenerAcksReliableAndAnswersReliably: a 26.70 client's reliable CONNECTREQUEST is acknowledged (every copy,
// handled once), and the answer to that client goes out as a reliable packet, resent until acknowledged.
func TestListenerAcksReliableAndAnswersReliably(t *testing.T) {
	const serverID, clientID uint64 = 11, 22
	l, err := ListenConfig{NetworkID: serverID}.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	rec := newSignalRecorder()
	l.Notify(rec)

	client, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	read := func() Packet {
		t.Helper()
		_ = client.SetReadDeadline(time.Now().Add(3 * time.Second))
		buf := make([]byte, 4096)
		n, _, err := client.ReadFrom(buf)
		if err != nil {
			t.Fatal(err)
		}
		pk, sender, err := Unmarshal(buf[:n])
		if err != nil || sender != serverID {
			t.Fatalf("read: sender=%d err=%v", sender, err)
		}
		return pk
	}

	req := sealed(vanillaReliable(clientID, serverID, 0x55, 4, "CONNECTREQUEST 7 v=0\r\n"))
	for range 2 { // a retransmission
		if _, err := client.WriteTo(req, l.conn.LocalAddr()); err != nil {
			t.Fatal(err)
		}
		if a, ok := read().(*AckPacket); !ok || a.RecipientID != clientID || a.SessionID != 0x55 || a.Sequence != 4 {
			t.Fatalf("want ack, got %+v", a)
		}
	}
	select {
	case s := <-rec.signals:
		if s.Type != nethernet.SignalTypeOffer || s.ConnectionID != 7 || s.NetworkID != strconv.FormatUint(clientID, 10) {
			t.Fatalf("signal %+v", s)
		}
	case <-time.After(time.Second):
		t.Fatal("no signal")
	}
	select {
	case s := <-rec.signals:
		t.Fatalf("retransmission handled twice: %+v", s)
	case <-time.After(100 * time.Millisecond):
	}

	answer := &nethernet.Signal{Type: nethernet.SignalTypeAnswer, ConnectionID: 7, Data: "v=0", NetworkID: strconv.FormatUint(clientID, 10)}
	if err := l.Signal(t.Context(), answer); err != nil {
		t.Fatal(err)
	}
	r, ok := read().(*ReliablePacket)
	if !ok || r.RecipientID != clientID || r.Inner.Data != answer.String() || r.Sequence == 0 || r.SessionID == 0 {
		t.Fatalf("want reliable answer, got %+v", r)
	}
	if again, ok := read().(*ReliablePacket); !ok || again.Sequence != r.Sequence { // unacknowledged: resent
		t.Fatalf("want resend, got %+v", again)
	}
	ack := Marshal(&AckPacket{RecipientID: serverID, SessionID: r.SessionID, Sequence: r.Sequence}, clientID)
	if _, err := client.WriteTo(ack, l.conn.LocalAddr()); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	if _, pending := l.pendingAcks.Load(r.Sequence); pending {
		t.Fatal("ack did not stop the resend")
	}
}
