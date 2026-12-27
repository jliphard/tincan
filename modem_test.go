package tincan

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/jliphard/tincan/tincanpb"
)

// fake is a scripted modem: the test reads the client's requests from it and
// writes the modem's side by hand, so every ordering can be played out.
type fake struct {
	t    *testing.T
	l    net.Listener
	conn net.Conn
	// What the fake says of itself; a version 1 modem unless a test sets it.
	welcome *pb.Welcome
	hello   *pb.Hello // what the client said
}

func newFake(t *testing.T) *fake {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f := &fake{t: t, l: l}
	t.Cleanup(func() {
		l.Close()
		if f.conn != nil {
			f.conn.Close()
		}
	})
	return f
}

// Which request a ToModem carries: its field number in tincan.proto.
const (
	reqHello      = 2
	reqConfigure  = 3
	reqListen     = 4
	reqConnect    = 5
	reqData       = 6
	reqDisconnect = 7
	reqAbort      = 8
	reqIdentify   = 9
	reqPing       = 10
)

// request reads the client's next request: its id, which it is, and the
// message itself.
func (f *fake) request() (id uint32, field int, msg *pb.ToModem) {
	f.t.Helper()
	f.conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	body, err := readFrame(f.conn)
	if err != nil {
		f.t.Fatalf("fake modem: %v", err)
	}
	msg = &pb.ToModem{}
	if err := proto.Unmarshal(body, msg); err != nil {
		f.t.Fatalf("fake modem: %v", err)
	}
	switch msg.Msg.(type) {
	case *pb.ToModem_Hello:
		field = reqHello
	case *pb.ToModem_Configure:
		field = reqConfigure
	case *pb.ToModem_Listen:
		field = reqListen
	case *pb.ToModem_Connect:
		field = reqConnect
	case *pb.ToModem_Data:
		field = reqData
	case *pb.ToModem_Disconnect:
		field = reqDisconnect
	case *pb.ToModem_Abort:
		field = reqAbort
	case *pb.ToModem_Identify:
		field = reqIdentify
	case *pb.ToModem_Ping:
		field = reqPing
	}
	return msg.Id, field, msg
}

// expect reads the next request, checks which it is, and returns its id.
func (f *fake) expect(field int) uint32 {
	f.t.Helper()
	id, got, _ := f.request()
	if got != field {
		f.t.Fatalf("fake modem: request %d where %d was expected", got, field)
	}
	return id
}

func (f *fake) send(m *pb.FromModem) {
	out, err := wrap(m)
	if err == nil {
		_, err = f.conn.Write(out)
	}
	if err != nil {
		f.t.Errorf("fake modem: %v", err)
	}
}

func (f *fake) result(id uint32, code ErrorCode) {
	f.send(&pb.FromModem{Msg: &pb.FromModem_Result{Result: &pb.Result{Id: id, Error: pb.Result_Error(code)}}})
}

func (f *fake) ok(field int) { f.t.Helper(); f.result(f.expect(field), OK) }

func (f *fake) connected(peer string, incoming bool) {
	f.send(&pb.FromModem{Msg: &pb.FromModem_Connected{Connected: &pb.Connected{Peer: peer, Incoming: incoming}}})
}

func (f *fake) data(p string) {
	f.send(&pb.FromModem{Msg: &pb.FromModem_Data{Data: &pb.Data{Payload: []byte(p)}}})
}

func (f *fake) progress(accepted, delivered uint64) {
	f.send(&pb.FromModem{Msg: &pb.FromModem_Progress{Progress: &pb.Progress{Accepted: accepted, Delivered: delivered}}})
}

func (f *fake) disconnected(e Ended) {
	f.send(&pb.FromModem{Msg: &pb.FromModem_Disconnected{Disconnected: &pb.Disconnected{
		Peer: e.Peer, Reason: pb.Disconnected_Reason(e.Reason),
		Delivered: e.Delivered, Lost: e.Lost, Received: e.Received,
	}}})
}

// open brings a client up against the fake and returns it.
func (f *fake) open(maxPayload uint32) *Modem {
	f.t.Helper()
	got := make(chan *Modem, 1)
	go func() {
		m, err := Open(context.Background(), f.l.Addr().String(), "W6AAA")
		if err != nil {
			f.t.Errorf("open: %v", err)
		}
		got <- m
	}()
	var err error
	if f.conn, err = f.l.Accept(); err != nil {
		f.t.Fatal(err)
	}
	id, field, hello := f.request()
	if field != reqHello {
		f.t.Fatalf("fake modem: request %d where Hello was expected", field)
	}
	f.hello = hello.GetHello()
	if f.welcome == nil {
		f.welcome = &pb.Welcome{Version: 1, Modem: "fake 1.0", QueueLimit: 4096}
	}
	f.welcome.MaxPayload = maxPayload
	f.send(&pb.FromModem{Msg: &pb.FromModem_Welcome{Welcome: f.welcome}})
	f.result(id, OK)
	if id, field, msg := f.request(); field != reqConfigure || msg.GetConfigure().GetMyCall() != "W6AAA" {
		f.t.Fatalf("configure: request %d, %v", field, msg)
	} else {
		f.result(id, OK)
	}
	m := <-got
	if m == nil {
		f.t.FailNow()
	}
	f.t.Cleanup(func() { m.Close() })
	return m
}

// dial starts a call on m and plays the modem's side up to the answer.
func (f *fake) dial(m *Modem) *Conn {
	f.t.Helper()
	got := make(chan net.Conn, 1)
	go func() {
		c, err := m.DialContext(context.Background(), "K7BBB")
		if err != nil {
			f.t.Errorf("dial: %v", err)
		}
		got <- c
	}()
	f.ok(reqConnect)
	f.connected("K7BBB", false)
	c := <-got
	if c == nil {
		f.t.FailNow()
	}
	return c.(*Conn)
}

func TestOpenLearnsWhatTheModemIs(t *testing.T) {
	f := newFake(t)
	m := f.open(2048)
	if w := m.Welcome(); w.Version != 1 || w.Modem != "fake 1.0" || w.MaxPayload != 2048 || w.QueueLimit != 4096 {
		t.Errorf("welcome: %+v", w)
	}
	done := make(chan error, 1)
	go func() { done <- m.Ping() }()
	f.ok(reqListen)
	if err := <-done; err != nil {
		t.Errorf("ping: %v", err)
	}
}

func TestSomethingElseOnThePortIsRefused(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go func() {
		c, _ := l.Accept()
		c.Write([]byte("HTTP/1.1 400 Bad Request\r\n\r\n"))
		time.Sleep(time.Second)
		c.Close()
	}()
	if _, err := Open(context.Background(), l.Addr().String(), "W6AAA"); err == nil {
		t.Error("opened something that is not a modem")
	}
}

func TestACallNobodyAnswersSaysSo(t *testing.T) {
	f := newFake(t)
	m := f.open(2048)
	got := make(chan error, 1)
	go func() {
		_, err := m.DialContext(context.Background(), "K7BBB")
		got <- err
	}()
	f.ok(reqConnect)
	f.disconnected(Ended{Peer: "K7BBB", Reason: NoAnswer})
	var ce *CallError
	if err := <-got; !errors.As(err, &ce) || ce.Reason != NoAnswer || ce.Peer != "K7BBB" {
		t.Errorf("got %v", err)
	}
	// And the modem is free for the next call.
	f.dial(m)
}

func TestACallTheModemRefusesIsNotWaitedFor(t *testing.T) {
	f := newFake(t)
	m := f.open(2048)
	got := make(chan error, 1)
	go func() {
		_, err := m.DialContext(context.Background(), "not a call sign")
		got <- err
	}()
	f.result(f.expect(reqConnect), BadArgument)
	var no *Refused
	if err := <-got; !errors.As(err, &no) || no.Code != BadArgument {
		t.Errorf("got %v", err)
	}
}

func TestCancellingACallTakesItBack(t *testing.T) {
	f := newFake(t)
	m := f.open(2048)
	ctx, cancel := context.WithCancel(context.Background())
	got := make(chan error, 1)
	go func() {
		_, err := m.DialContext(ctx, "K7BBB")
		got <- err
	}()
	f.ok(reqConnect)
	cancel()
	f.ok(reqAbort)
	select {
	case err := <-got:
		t.Fatalf("returned before the modem said how the call ended: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	f.disconnected(Ended{Peer: "K7BBB", Reason: Aborted})
	if err := <-got; !errors.Is(err, context.Canceled) {
		t.Errorf("got %v", err)
	}
}

func TestOnlyOneCallAtATime(t *testing.T) {
	f := newFake(t)
	m := f.open(2048)
	f.dial(m)
	if _, err := m.DialContext(context.Background(), "N0CCC"); !errors.Is(err, ErrBusy) {
		t.Errorf("got %v", err)
	}
}

func TestWritesAreCutToWhatTheModemTakesAndWaitWhenItIsFull(t *testing.T) {
	f := newFake(t)
	m := f.open(4)
	c := f.dial(m)
	wrote := make(chan error, 1)
	go func() {
		_, err := c.Write([]byte("abcdefghij"))
		wrote <- err
	}()
	var got []byte
	take := func() {
		id, field, msg := f.request()
		if field != reqData {
			t.Fatalf("request %d where data was expected", field)
		}
		got = append(got, msg.GetData().GetPayload()...)
		f.result(id, OK)
	}
	take() // abcd
	take() // efgh
	// The queue is full: the last piece is refused until something is confirmed.
	id, _, _ := f.request()
	f.result(id, QueueFull)
	select {
	case err := <-wrote:
		t.Fatalf("write returned with the queue full: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	if n := c.TxBufferLen(); n != 8 {
		t.Errorf("unconfirmed: %d, want 8", n)
	}
	f.progress(8, 4)
	take() // ij, tried again
	if err := <-wrote; err != nil {
		t.Fatal(err)
	}
	if string(got) != "abcdefghij" {
		t.Errorf("the modem was given %q", got)
	}

	flushed := make(chan error, 1)
	go func() { flushed <- c.Flush() }()
	select {
	case err := <-flushed:
		t.Fatalf("flush returned with bytes unconfirmed: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	f.progress(10, 10)
	if err := <-flushed; err != nil {
		t.Errorf("flush: %v", err)
	}
	if n := c.TxBufferLen(); n != 0 {
		t.Errorf("unconfirmed after flush: %d", n)
	}
}

func TestCloseWaitsForTheModemsAccountAndReportsLoss(t *testing.T) {
	f := newFake(t)
	m := f.open(2048)

	c := f.dial(m)
	closed := make(chan error, 1)
	go func() { closed <- c.Close() }()
	f.ok(reqDisconnect)
	select {
	case err := <-closed:
		t.Fatalf("close returned before the modem said the session was over: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	f.disconnected(Ended{Peer: "K7BBB", Reason: ClosedByHost, Delivered: 300, Received: 20})
	if err := <-closed; err != nil {
		t.Errorf("clean close: %v", err)
	}
	if e, ok := c.Ended(); !ok || e.Delivered != 300 || e.Received != 20 {
		t.Errorf("ended: %+v %v", e, ok)
	}
	if err := c.Close(); err != nil {
		t.Errorf("second close: %v", err)
	}
	if _, err := c.Write([]byte("x")); !errors.Is(err, io.ErrClosedPipe) {
		t.Errorf("write after close: %v", err)
	}

	c = f.dial(m)
	go func() { closed <- c.Close() }()
	f.ok(reqDisconnect)
	f.disconnected(Ended{Peer: "K7BBB", Reason: TimedOut, Delivered: 100, Lost: 57})
	if err := <-closed; err == nil {
		t.Error("57 bytes were lost and close said nothing")
	}
}

func TestReadGivesEverythingThenSaysHowItEnded(t *testing.T) {
	f := newFake(t)
	m := f.open(2048)

	c := f.dial(m)
	f.data("hello ")
	f.data("there")
	f.disconnected(Ended{Peer: "K7BBB", Reason: ClosedByPeer, Received: 11})
	got, err := io.ReadAll(c)
	if err != nil || string(got) != "hello there" {
		t.Errorf("read %q, %v", got, err)
	}
	if err := c.Close(); err != nil {
		t.Errorf("close after the other station closed: %v", err)
	}

	c = f.dial(m)
	f.data("partial")
	f.disconnected(Ended{Peer: "K7BBB", Reason: TimedOut, Received: 7})
	got, err = io.ReadAll(c)
	if string(got) != "partial" || err == nil {
		t.Errorf("a link that timed out read as %q, %v", got, err)
	}
}

func TestReadDeadline(t *testing.T) {
	f := newFake(t)
	c := f.dial(f.open(2048))
	c.SetReadDeadline(time.Now().Add(30 * time.Millisecond))
	if _, err := c.Read(make([]byte, 8)); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Errorf("got %v", err)
	}
	c.SetReadDeadline(time.Time{})
	f.data("late")
	b := make([]byte, 8)
	if n, err := c.Read(b); err != nil || string(b[:n]) != "late" {
		t.Errorf("read %q, %v", b[:n], err)
	}
}

func TestListenHandsOverEachCall(t *testing.T) {
	f := newFake(t)
	m := f.open(2048)
	got := make(chan net.Listener, 1)
	go func() {
		l, err := m.Listen()
		if err != nil {
			t.Errorf("listen: %v", err)
		}
		got <- l
	}()
	f.ok(reqListen)
	l := <-got
	f.connected("N0CCC", true)
	c, err := l.Accept()
	if err != nil {
		t.Fatal(err)
	}
	if c.RemoteAddr().String() != "N0CCC" || c.LocalAddr().String() != "W6AAA" || c.RemoteAddr().Network() != "tincan" {
		t.Errorf("addresses: %v %v", c.LocalAddr(), c.RemoteAddr())
	}
	f.disconnected(Ended{Peer: "N0CCC", Reason: ClosedByPeer})

	closed := make(chan error, 1)
	go func() { closed <- l.Close() }()
	f.ok(reqListen)
	if err := <-closed; err != nil {
		t.Errorf("close: %v", err)
	}
	if _, err := l.Accept(); !errors.Is(err, net.ErrClosed) {
		t.Errorf("accept after close: %v", err)
	}
}

func TestLosingTheModemEndsEverything(t *testing.T) {
	f := newFake(t)
	m := f.open(2048)
	c := f.dial(m)
	read := make(chan error, 1)
	go func() {
		_, err := c.Read(make([]byte, 8))
		read <- err
	}()
	f.conn.Close()
	if err := <-read; err == nil || err == io.EOF {
		t.Errorf("read after the modem went away: %v", err)
	}
	if err := m.Ping(); err == nil {
		t.Error("ping after the modem went away succeeded")
	}
	if err := c.Close(); err == nil {
		t.Error("close after the modem went away reported a clean end")
	}
}

func TestAbortEndsASessionAtOnce(t *testing.T) {
	f := newFake(t)
	m := f.open(2048)
	if !m.Idle() {
		t.Error("a modem with nothing under way is not idle")
	}
	c := f.dial(m)
	if m.Idle() {
		t.Error("a modem with a session open is idle")
	}
	done := make(chan error, 1)
	go func() { done <- m.Abort() }()
	f.ok(reqAbort)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	f.disconnected(Ended{Peer: "K7BBB", Reason: Aborted, Lost: 12})
	if _, err := c.Read(make([]byte, 8)); err == nil || err == io.EOF {
		t.Errorf("read after abort: %v", err)
	}
	for i := 0; !m.Idle(); i++ {
		if i > 100 {
			t.Fatal("never idle after abort")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestLosingTheModemEndsACallInProgress(t *testing.T) {
	f := newFake(t)
	m := f.open(2048)
	got := make(chan error, 1)
	go func() {
		_, err := m.DialContext(context.Background(), "K7BBB")
		got <- err
	}()
	f.ok(reqConnect)
	f.conn.Close()
	select {
	case err := <-got:
		if err == nil {
			t.Error("a call was answered by a modem that had gone")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the call never returned")
	}
}

// ---------------------------------------------------------------- version 2

// two makes the fake a version 2 modem with three bandwidths.
func (f *fake) two(heartbeatS uint32) *fake {
	f.welcome = &pb.Welcome{
		Version: 2, Modem: "fake 2.0", QueueLimit: 4096,
		BandwidthsHz: []uint32{500, 2300, 2750}, HeartbeatS: heartbeatS, AuxCalls: 4, HostBuffer: 1 << 20,
	}
	return f
}

// quiet stops the client's own pings for a test that reads every request.
func quiet(t *testing.T) {
	was := Keepalive
	Keepalive = 0
	t.Cleanup(func() { Keepalive = was })
}

func TestAVersionTwoModemSaysWhatItCanDo(t *testing.T) {
	quiet(t)
	f := newFake(t).two(0)
	m := f.open(2048)
	if f.hello.GetVersion() != 2 || f.hello.GetKeepaliveS() != 0 {
		t.Errorf("hello: %v", f.hello)
	}
	w := m.Welcome()
	if w.Version != 2 || len(w.Bandwidths) != 3 || w.Bandwidths[2] != 2750 || w.AuxCalls != 4 || w.HostBuffer != 1<<20 {
		t.Errorf("welcome: %+v", w)
	}
	done := make(chan error, 1)
	go func() { done <- m.Ping() }()
	f.ok(reqPing)
	if err := <-done; err != nil {
		t.Errorf("ping: %v", err)
	}
}

func TestBandwidthIsAskedForAndTheAnswerReported(t *testing.T) {
	quiet(t)
	f := newFake(t).two(0)
	m := f.open(2048)

	done := make(chan error, 1)
	go func() { done <- m.SetBandwidth(2300) }()
	id, field, msg := f.request()
	if field != reqConfigure || msg.GetConfigure().GetBandwidthHz() != 2300 || msg.GetConfigure().GetMyCall() != "" {
		t.Fatalf("configure: %v", msg)
	}
	f.result(id, OK)
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	// One call asks for less than the standing setting, and the modems settle on less still.
	m.Bandwidth = 2300
	m.CallAs = "TEST1"
	got := make(chan net.Conn, 1)
	go func() {
		c, err := m.DialContext(context.Background(), "K7BBB")
		if err != nil {
			t.Errorf("dial: %v", err)
		}
		got <- c
	}()
	id, field, msg = f.request()
	if field != reqConnect || msg.GetConnect().GetBandwidthHz() != 2300 || msg.GetConnect().GetCallAs() != "TEST1" {
		t.Fatalf("connect: %v", msg)
	}
	f.result(id, OK)
	f.send(&pb.FromModem{Msg: &pb.FromModem_Connected{Connected: &pb.Connected{Peer: "K7BBB", BandwidthHz: 500, Called: "TEST1"}}})
	c := (<-got).(*Conn)
	if c.Bandwidth() != 500 || c.LocalAddr().String() != "TEST1" {
		t.Errorf("bandwidth %d, local %v", c.Bandwidth(), c.LocalAddr())
	}
}

func TestACallToAnAuxiliaryCallSignSaysWhichWasCalled(t *testing.T) {
	quiet(t)
	f := newFake(t).two(0)
	m := f.open(2048)

	done := make(chan error, 1)
	go func() { done <- m.SetAuxCalls("W6AAA-5", "TEST1") }()
	id, field, msg := f.request()
	if calls := msg.GetConfigure().GetAuxCalls().GetCalls(); field != reqConfigure || len(calls) != 2 || calls[1] != "TEST1" {
		t.Fatalf("configure: %v", msg)
	}
	f.result(id, OK)
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	lis := make(chan net.Listener, 1)
	go func() {
		l, err := m.Listen()
		if err != nil {
			t.Errorf("listen: %v", err)
		}
		lis <- l
	}()
	f.ok(reqListen)
	l := <-lis
	f.send(&pb.FromModem{Msg: &pb.FromModem_Connected{Connected: &pb.Connected{Peer: "N0CCC", Incoming: true, BandwidthHz: 2300, Called: "TEST1"}}})
	c, err := l.Accept()
	if err != nil {
		t.Fatal(err)
	}
	if c.LocalAddr().String() != "TEST1" || c.RemoteAddr().String() != "N0CCC" {
		t.Errorf("addresses: %v %v", c.LocalAddr(), c.RemoteAddr())
	}

	// Clearing them is a list that is there and empty, not a list left out.
	go func() { done <- m.SetAuxCalls() }()
	id, _, msg = f.request()
	if a := msg.GetConfigure().GetAuxCalls(); a == nil || len(a.GetCalls()) != 0 {
		t.Fatalf("clearing: %v", msg)
	}
	f.result(id, OK)
	<-done
}

func TestAVersionOneModemIsNotAskedForWhatItLacks(t *testing.T) {
	f := newFake(t)
	m := f.open(2048)
	var r *Refused
	if err := m.SetBandwidth(500); !errors.As(err, &r) || r.Code != Unsupported {
		t.Errorf("bandwidth: %v", err)
	}
	if err := m.SetAuxCalls("TEST1"); !errors.As(err, &r) || r.Code != Unsupported {
		t.Errorf("aux calls: %v", err)
	}
	// Nothing was sent: the next thing the modem reads is the ping.
	done := make(chan error, 1)
	go func() { done <- m.Ping() }()
	f.ok(reqListen)
	<-done
}

func TestAnIdleClientKeepsItsPromiseToSaySomething(t *testing.T) {
	was := Keepalive
	Keepalive = time.Second
	t.Cleanup(func() { Keepalive = was })
	f := newFake(t).two(0)
	f.open(2048)
	if f.hello.GetKeepaliveS() != 1 {
		t.Fatalf("hello: %v", f.hello)
	}
	start := time.Now()
	for i := 0; i < 2; i++ {
		f.ok(reqPing)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Errorf("two pings took %v where one a second was promised", d)
	}
}

func TestAModemThatGoesSilentIsGivenUp(t *testing.T) {
	quiet(t)
	f := newFake(t).two(1)
	m := f.open(2048)
	c := f.dial(m)
	// It promised something every second and now says nothing.
	start := time.Now()
	_, err := c.Read(make([]byte, 1))
	if !errors.Is(err, ErrSilent) {
		t.Errorf("read: %v", err)
	}
	if d := time.Since(start); d < 2*time.Second || d > 5*time.Second {
		t.Errorf("given up after %v where three seconds were allowed", d)
	}
	if !errors.Is(m.Ping(), ErrSilent) {
		t.Error("the connection outlived the modem")
	}
}

func TestEveryCallSaysWhoIsCalling(t *testing.T) {
	quiet(t)
	f := newFake(t).two(0)
	m := f.open(2048)
	call := func(dial func() (net.Conn, error), as string) {
		t.Helper()
		got := make(chan net.Conn, 1)
		go func() {
			c, err := dial()
			if err != nil {
				t.Errorf("dial: %v", err)
			}
			got <- c
		}()
		id, field, msg := f.request()
		if field != reqConnect || msg.GetConnect().GetTo() != "K7BBB" || msg.GetConnect().GetCallAs() != as {
			t.Fatalf("connect: %v", msg)
		}
		f.result(id, OK)
		f.send(&pb.FromModem{Msg: &pb.FromModem_Connected{Connected: &pb.Connected{Peer: "K7BBB", Called: as}}})
		c := <-got
		if c.LocalAddr().String() != as {
			t.Errorf("local address %v, called as %s", c.LocalAddr(), as)
		}
		closed := make(chan error, 1)
		go func() { closed <- c.Close() }()
		f.ok(reqDisconnect)
		f.disconnected(Ended{Peer: "K7BBB", Reason: ClosedByHost})
		<-closed
	}
	// With nothing said, as the station itself; and for one call, as it asks.
	call(func() (net.Conn, error) { return m.DialContext(context.Background(), "K7BBB") }, "W6AAA")
	call(func() (net.Conn, error) { return m.DialAs(context.Background(), "W6AAA-T", "K7BBB") }, "W6AAA-T")
	call(func() (net.Conn, error) { return m.DialContext(context.Background(), "K7BBB") }, "W6AAA")
}

func TestAVersionOneModemCallsOnlyAsItself(t *testing.T) {
	f := newFake(t)
	m := f.open(2048)
	var r *Refused
	if _, err := m.DialAs(context.Background(), "W6AAA-T", "K7BBB"); !errors.As(err, &r) || r.Code != Unsupported {
		t.Errorf("dial as another: %v", err)
	}
	// As itself it is not told who is calling: version 1 has no such field.
	go m.DialAs(context.Background(), "W6AAA", "K7BBB")
	_, field, msg := f.request()
	if field != reqConnect || msg.GetConnect().GetCallAs() != "" {
		t.Errorf("connect: %v", msg)
	}
}
