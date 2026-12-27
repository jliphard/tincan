package tincan

import (
	"encoding/hex"
	"testing"
	"time"

	pb "github.com/jliphard/tincan/tincanpb"
)

// The bytes here are the reference vectors that the Ratchet modem's own tests
// use for its side of the interface, written by the Python Protocol Buffers
// library. A match means this client and that modem agree on the wire.

func TestRequestsHaveTheExpectedBytes(t *testing.T) {
	for _, v := range []struct {
		want string
		id   uint32
		msg  *pb.ToModem
	}{
		{"0801120f0802120b6578616d706c6520312e30", 1, helloMsg("example 1.0", 0)},
		{"080112110802120b6578616d706c6520312e30180f", 1, helloMsg("example 1.0", 15*time.Second)},
		{"08051a0320f403", 5, bandwidthMsg(500)},
		{"08061a122a100a0757364141412d350a055445535431", 6, auxCallsMsg([]string{"W6AAA-5", "TEST1"})},
		{"08071a022a00", 7, auxCallsMsg(nil)},
		{"080b2a0a0a054b3742424218fc11", 11, connectMsg("K7BBB", 2300, "")},
		{"080c2a110a054b3742424218fc1122055445535431", 12, connectMsg("K7BBB", 2300, "TEST1")},
		{"08135200", 19, pingMsg()},
		{"08041a070a055736414141", 4, configureMsg("W6AAA")},
		{"080822020801", 8, listenMsg(true)},
		{"08092200", 9, listenMsg(false)},
		{"080a2a070a054b37424242", 10, connectMsg("K7BBB", 0, "")},
		{"080c32070a0568656c6c6f", 12, dataMsg([]byte("hello"))},
		{"080f32070a0500ff800a00", 15, dataMsg([]byte{0, 255, 128, 10, 0})},
		{"08103a00", 16, disconnectMsg()},
		{"08114200", 17, abortMsg()},
		{"08124a00", 18, identifyMsg()},
		{"0880013a00", 128, disconnectMsg()},
	} {
		got, err := frame(v.id, v.msg)
		if err != nil {
			t.Fatal(err)
		}
		if got[0] != 0xD7 || got[1] != 0x52 || int(got[2])<<8|int(got[3]) != len(got)-4 {
			t.Errorf("request %d: bad framing % x", v.id, got[:4])
		}
		if h := hex.EncodeToString(got[4:]); h != v.want {
			t.Errorf("request %d: got %s, want %s", v.id, h, v.want)
		}
	}
}

func TestEventsAreReadFromTheExpectedBytes(t *testing.T) {
	read := func(h string) event {
		t.Helper()
		b, err := hex.DecodeString(h)
		if err != nil {
			t.Fatal(err)
		}
		ev, err := decode(b)
		if err != nil {
			t.Fatalf("%s: %v", h, err)
		}
		return ev
	}
	if ev := read("0a1e08011213726174636865742d6d6f64656d20302e352e3018801020808001"); ev.kind != evWelcome ||
		ev.welcome.Version != 1 || ev.welcome.Modem != "ratchet-modem 0.5.0" || ev.welcome.MaxPayload != 2048 ||
		ev.welcome.QueueLimit != 16384 || ev.welcome.Bandwidths != nil || ev.welcome.Heartbeat != 0 {
		t.Errorf("welcome: %+v", ev.welcome)
	}
	if w := read("0a2b08021213726174636865742d6d6f64656d20302e362e30188010208080012a02ec0e300a38044080808002").welcome; w.Version != 2 ||
		len(w.Bandwidths) != 1 || w.Bandwidths[0] != 1900 || w.Heartbeat != 10*time.Second || w.AuxCalls != 4 || w.HostBuffer != 4<<20 {
		t.Errorf("version 2 welcome: %+v", w)
	}
	if w := read("0a0d080212016d2a06f403fc11be15").welcome; len(w.Bandwidths) != 3 || w.Bandwidths[1] != 2300 {
		t.Errorf("three bandwidths: %+v", w)
	}
	if ev := read("22130a054b37424242100118ec0e22055445535431"); ev.kind != evConnected || ev.peer != "K7BBB" || !ev.incoming ||
		ev.bandwidth != 1900 || ev.called != "TEST1" {
		t.Errorf("version 2 connected: %+v", ev)
	}
	if ev := read("1218084d10011a126e6f2073657373696f6e206973206f70656e"); ev.kind != evResult ||
		ev.result != (result{77, WrongState, "no session is open"}) {
		t.Errorf("result: %+v", ev.result)
	}
	if ev := read("120408041003"); ev.result != (result{4, QueueFull, ""}) {
		t.Errorf("queue full: %+v", ev.result)
	}
	if ev := read("12020801"); ev.result != (result{1, OK, ""}) {
		t.Errorf("ok: %+v", ev.result)
	}
	if ev := read("1a0b080312054b374242421801"); ev.kind != evStatus || ev.status != (Status{Closing, "K7BBB", true}) {
		t.Errorf("status: %+v", ev.status)
	}
	if ev := read("22090a0557364141411001"); ev.kind != evConnected || ev.peer != "W6AAA" || !ev.incoming {
		t.Errorf("connected: %+v", ev)
	}
	if ev := read("22070a054b37424242"); ev.peer != "K7BBB" || ev.incoming {
		t.Errorf("connected: %+v", ev)
	}
	if ev := read("2a030a0178"); ev.kind != evData || string(ev.data) != "x" {
		t.Errorf("data: %+v", ev)
	}
	if ev := read("2a00"); ev.kind != evData || len(ev.data) != 0 {
		t.Errorf("empty data: %+v", ev)
	}
	if ev := read("320608b00910b303"); ev.kind != evProgress || ev.accepted != 1200 || ev.delivered != 435 {
		t.Errorf("progress: %+v", ev)
	}
	if ev := read("321208ffffffffffffffffff0110808080808020"); ev.accepted != 1<<64-1 || ev.delivered != 1<<40 {
		t.Errorf("large progress: %+v", ev)
	}
	if ev := read("3a110a054b37424242100118b009200728b702"); ev.kind != evDisconnected ||
		ev.ended != (Ended{"K7BBB", ClosedByPeer, 1200, 7, 311}) {
		t.Errorf("disconnected: %+v", ev.ended)
	}
	if ev := read("3a0f0a054b37424242100418c02528ba02"); ev.ended != (Ended{"K7BBB", Aborted, 4800, 0, 314}) {
		t.Errorf("aborted: %+v", ev.ended)
	}
	if ev := read("3a00"); ev.kind != evDisconnected || ev.ended != (Ended{}) {
		t.Errorf("empty disconnected: %+v", ev.ended)
	}
	if ev := read("42020801"); ev.kind != evTransmit || !ev.transmit {
		t.Errorf("transmit: %+v", ev)
	}
	if ev := read("4a0c0d0000d04010041d00007542"); ev.kind != evLink || ev.link != (Link{6.5, 4, 61.25, 0}) {
		t.Errorf("link: %+v", ev.link)
	}
	if ev := read("4a0a0d000070c02500800f43"); ev.link != (Link{-3.75, 0, 0, 143.5}) {
		t.Errorf("link: %+v", ev.link)
	}
	if ev := read("52130a05573641414112054b374242421d00004441"); ev.kind != evHeard || ev.heard != (Heard{"W6AAA", "K7BBB", 12.25}) {
		t.Errorf("heard: %+v", ev.heard)
	}
}

func TestWhatANewerModemAddsIsPassedOver(t *testing.T) {
	// A Connected with fields this client has never heard of, of every wire
	// type, and then an event kind it has never heard of.
	b, _ := hex.DecodeString("22220a054b374242427807820103616263f00101fd0100000000e9010000000000000000")
	ev, err := decode(b)
	if err != nil || ev.kind != evConnected || ev.peer != "K7BBB" {
		t.Errorf("newer fields: %+v, %v", ev, err)
	}
	b, _ = hex.DecodeString("c202020801")
	if ev, err := decode(b); err != nil || ev.kind != 0 {
		t.Errorf("newer kind: %+v, %v", ev, err)
	}
	// And a message cut short is an error, not a guess.
	b, _ = hex.DecodeString("22090a0557")
	if _, err := decode(b); err == nil {
		t.Error("a message cut short was accepted")
	}
}
