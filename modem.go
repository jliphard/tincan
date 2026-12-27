// Package tincan is a client for Tincan, a host interface for radio modems.
//
// Tincan is one TCP connection carrying Protocol Buffers
// messages in both directions: requests, their answers, received data and
// events, all in one ordered stream. Because of that order this client has no
// timeouts of its own and no guessing: a call is over when the modem says
// which way it ended, and a session is closed when the modem says how many
// bytes the other station confirmed.
//
// Open connects to a modem. A Modem dials with DialContext and accepts calls
// through Listen; both give a net.Conn for the session. One session at a
// time: that is what a half-duplex radio link allows.
package tincan

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/jliphard/tincan/tincanpb"
)

// DefaultAddr is where a modem listens for its host by default.
const DefaultAddr = "localhost:7300"

// ErrBusy is returned when a call is asked for while another is in hand.
var ErrBusy = errors.New("tincan: the modem is busy with another call")

// ErrClosed is returned once the connection to the modem is gone.
var ErrClosed = errors.New("tincan: connection to the modem closed")

// A Refused is a request the modem turned down.
type Refused struct {
	Code   ErrorCode
	Detail string
}

func (e *Refused) Error() string {
	if e.Detail == "" {
		return "tincan: " + e.Code.String()
	}
	return "tincan: " + e.Code.String() + ": " + e.Detail
}

// A CallError is a call that did not become a session.
type CallError struct {
	Peer   string
	Reason Reason
}

func (e *CallError) Error() string { return fmt.Sprintf("tincan: call to %s: %s", e.Peer, e.Reason) }

// Modem is a connection to a modem's host port.
type Modem struct {
	// OnLink, if set before a session starts, is called with each
	// measurement the modem reports. OnHeard likewise for stations heard
	// while idle. Both run on the reading goroutine: return quickly.
	OnLink  func(Link)
	OnHeard func(Heard)

	// Bandwidth, if not zero, is the widest bandwidth in Hz asked for on
	// each call made, in place of the standing setting SetBandwidth makes.
	Bandwidth uint32

	// CallAs, if not empty, is the call sign calls are made as, in place of
	// the station's own. It need not be one given to SetAuxCalls.
	CallAs string

	// Network is the name the sessions' addresses give for their network:
	// what net.Addr's Network method returns. It is "tincan" unless set,
	// before the first session, to the name of the modem or mode in use.
	Network string

	conn    net.Conn
	myCall  string
	welcome Welcome
	heard   atomic.Int64 // when the modem last said anything, in Unix nanoseconds
	said    atomic.Int64 // when this client last asked anything

	// One request at a time: the modem answers in the order asked, and
	// taking turns keeps "the next Result is mine" true.
	ask    sync.Mutex
	answer chan result

	mu        sync.Mutex
	nextID    uint32
	err       error         // why the connection ended; nil while it is up
	done      chan struct{} // closed with err
	status    Status
	sess      *Conn
	dial      chan dialed // waiting for the outcome of a Connect
	listening bool
	incoming  chan *Conn
}

type dialed struct {
	conn *Conn
	err  error
}

// Keepalive is how often this client promises a version 2 modem it will say
// something, sending a Ping when it has nothing else. The modem takes a host
// silent for three times as long for lost and ends what it was doing for it,
// so a host program that hangs does not leave a transmitter in a session.
// Set it before Open; zero makes no promise.
var Keepalive = 15 * time.Second

// ErrSilent is why the connection ended when the modem stopped talking: it
// promised in its Welcome to say something every so often, and three such
// intervals passed with nothing.
var ErrSilent = errors.New("tincan: the modem has gone silent")

// Open connects to the modem at addr and sets the station's call sign.
func Open(ctx context.Context, addr, myCall string) (*Modem, error) {
	var d net.Dialer
	c, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	m := &Modem{
		conn:     c,
		myCall:   myCall,
		answer:   make(chan result, 1),
		done:     make(chan struct{}),
		incoming: make(chan *Conn, 1),
	}
	m.heard.Store(time.Now().UnixNano())
	// The modem's first two messages are its Welcome and the Result of Hello.
	stop := context.AfterFunc(ctx, func() { c.Close() })
	defer stop()
	welcomed := make(chan Welcome, 1)
	go m.read(welcomed)
	if err := m.request(helloMsg("tincan-go", Keepalive)); err != nil {
		m.fail(err)
		return nil, err
	}
	select {
	case m.welcome = <-welcomed:
	default:
		m.fail(errors.New("tincan: the modem did not introduce itself"))
		return nil, m.err
	}
	if v := m.welcome.Version; v < 1 || v > Version {
		err := fmt.Errorf("tincan: the modem speaks version %d of the interface and this client versions 1 to %d", v, Version)
		m.fail(err)
		return nil, err
	}
	if err := m.request(configureMsg(myCall)); err != nil {
		m.fail(err)
		return nil, err
	}
	if m.welcome.Version >= 2 {
		go m.watch(Keepalive, m.welcome.Heartbeat)
	}
	return m, nil
}

// watch keeps this client's promise to the modem and holds the modem to its
// own: a Ping when nothing has been asked for a while, and the end of the
// connection when the modem has said nothing for three of its heartbeats.
func (m *Modem) watch(keepalive, heartbeat time.Duration) {
	if keepalive <= 0 && heartbeat <= 0 {
		return
	}
	every := time.Second
	for _, d := range []time.Duration{keepalive / 4, heartbeat / 4} {
		if d > 0 && d < every {
			every = d
		}
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-m.done:
			return
		case now := <-t.C:
			if heartbeat > 0 && now.Sub(time.Unix(0, m.heard.Load())) > 3*heartbeat {
				m.fail(ErrSilent)
				return
			}
			// Half the promised interval leaves room for a slow answer.
			if keepalive > 0 && now.Sub(time.Unix(0, m.said.Load())) > keepalive/2 {
				go m.request(pingMsg())
			}
		}
	}
}

// SetBandwidth sets the widest bandwidth the modem may use, in Hz, for calls
// made and calls answered: one of Welcome().Bandwidths. The modems may settle
// on less, and a session's Bandwidth says what they settled on. A version 1
// modem has no such setting and refuses.
func (m *Modem) SetBandwidth(hz uint32) error {
	if m.welcome.Version < 2 {
		return &Refused{Unsupported, "the modem speaks version 1 of the interface, which has no bandwidth setting"}
	}
	return m.request(bandwidthMsg(hz))
}

// SetAuxCalls sets the further call signs the modem answers to, besides the
// station's own: at most Welcome().AuxCalls of them. It replaces any set
// before, and none clears them. A session opened by a call to one of them
// has it as its LocalAddr.
func (m *Modem) SetAuxCalls(calls ...string) error {
	if m.welcome.Version < 2 {
		return &Refused{Unsupported, "the modem speaks version 1 of the interface, which has no auxiliary call signs"}
	}
	return m.request(auxCallsMsg(calls))
}

// Welcome is what the modem said about itself.
func (m *Modem) Welcome() Welcome { return m.welcome }

// Status is the modem's state as last reported.
func (m *Modem) Status() Status {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.status
}

// Ping asks the modem something harmless and waits for the answer.
func (m *Modem) Ping() error {
	if m.welcome.Version >= 2 {
		return m.request(pingMsg())
	}
	// Version 1 has no Ping: say again whether to listen, which changes nothing.
	m.mu.Lock()
	on := m.listening
	m.mu.Unlock()
	return m.request(listenMsg(on))
}

// Idle reports whether the modem has no call under way and no session open.
func (m *Modem) Idle() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.sess == nil && m.dial == nil
}

// Abort ends a call or a session at once, without the closing handshake.
// Bytes not yet confirmed are lost, and the session's Close reports them.
// With nothing under way the modem refuses, and Abort returns that.
func (m *Modem) Abort() error { return m.request(abortMsg()) }

// Identify has the modem send the station's call sign, if it is idle.
func (m *Modem) Identify() error { return m.request(identifyMsg()) }

// Close ends the connection to the modem. A session in progress is lost;
// close the session first to end it properly.
func (m *Modem) Close() error {
	m.fail(ErrClosed)
	return nil
}

// fail records why the connection ended, once, and wakes everything waiting.
func (m *Modem) fail(err error) {
	if errors.Is(err, io.EOF) {
		// The modem hanging up is not the orderly end of anything.
		err = fmt.Errorf("tincan: the modem closed the connection: %w", io.ErrUnexpectedEOF)
	}
	m.mu.Lock()
	if m.err != nil {
		m.mu.Unlock()
		return
	}
	m.err = err
	close(m.done)
	sess, dial := m.sess, m.dial
	m.sess, m.dial = nil, nil
	m.mu.Unlock()
	m.conn.Close()
	if sess != nil {
		sess.finish(Ended{Peer: sess.peer, Reason: Aborted}, err)
	}
	if dial != nil {
		dial <- dialed{err: err}
	}
}

// request sends one request and waits for the modem's answer to it.
func (m *Modem) request(msg *pb.ToModem) error {
	m.ask.Lock()
	defer m.ask.Unlock()
	m.mu.Lock()
	if m.err != nil {
		m.mu.Unlock()
		return m.err
	}
	m.nextID++
	id := m.nextID
	m.mu.Unlock()
	out, err := frame(id, msg)
	if err != nil {
		return err
	}
	m.said.Store(time.Now().UnixNano())
	if _, err := m.conn.Write(out); err != nil {
		m.fail(err)
		return err
	}
	select {
	case r := <-m.answer:
		if r.id != id {
			err := fmt.Errorf("tincan: answer to request %d where %d was expected", r.id, id)
			m.fail(err)
			return err
		}
		if r.code != OK {
			return &Refused{r.code, r.detail}
		}
		return nil
	case <-m.done:
		return m.err
	}
}

// read is the one goroutine that reads from the modem. Everything the modem
// says passes through here in the order it was said.
func (m *Modem) read(welcomed chan<- Welcome) {
	for {
		body, err := readFrame(m.conn)
		if err != nil {
			m.fail(err)
			return
		}
		ev, err := decode(body)
		if err != nil {
			m.fail(err)
			return
		}
		m.heard.Store(time.Now().UnixNano())
		switch ev.kind {
		case evWelcome:
			select {
			case welcomed <- ev.welcome:
			default:
			}
		case evResult:
			m.answer <- ev.result
		case evStatus:
			m.mu.Lock()
			m.status = ev.status
			m.mu.Unlock()
		case evConnected:
			m.connected(ev)
		case evData:
			if s := m.session(); s != nil {
				s.deliver(ev.data)
			}
		case evProgress:
			if s := m.session(); s != nil {
				s.progress(ev.accepted, ev.delivered)
			}
		case evDisconnected:
			m.disconnected(ev.ended)
		case evLink:
			if m.OnLink != nil {
				m.OnLink(ev.link)
			}
		case evHeard:
			if m.OnHeard != nil {
				m.OnHeard(ev.heard)
			}
		}
	}
}

func (m *Modem) session() *Conn {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.sess
}

func (m *Modem) connected(ev event) {
	s := newConn(m, ev.peer)
	s.bandwidth, s.called = ev.bandwidth, ev.called
	m.mu.Lock()
	m.sess = s
	dial := m.dial
	m.dial = nil
	m.mu.Unlock()
	if dial != nil {
		// A station can call us in the instant we set out to call
		// another. Either way there is a session, and it goes to the dial.
		dial <- dialed{conn: s}
		return
	}
	select {
	case m.incoming <- s:
	default:
		// Nobody is accepting. The call is answered at the radio already,
		// so end it politely instead of leaving the other station waiting.
		go s.Close()
	}
}

func (m *Modem) disconnected(e Ended) {
	m.mu.Lock()
	sess, dial := m.sess, m.dial
	m.sess, m.dial = nil, nil
	m.mu.Unlock()
	if sess != nil {
		sess.finish(e, nil)
	}
	if dial != nil {
		dial <- dialed{err: &CallError{e.Peer, e.Reason}}
	}
}

// DialContext calls the station with the given call sign. It returns when
// the other station has answered, or with a *CallError when the modem has
// given up. Cancelling ctx takes the call back.
func (m *Modem) DialContext(ctx context.Context, call string) (net.Conn, error) {
	return m.DialAs(ctx, m.CallAs, call)
}

// DialAs is DialContext under the call sign as, for this call alone: the
// station's own with a suffix, say. Empty means CallAs, or failing that the
// station's own. A version 2 modem is told on every call who is calling; a
// version 1 modem has no way to be told and calls as the station's own, so
// asking it for anything else is refused.
func (m *Modem) DialAs(ctx context.Context, as, call string) (net.Conn, error) {
	if as == "" {
		as = m.CallAs
	}
	if as == "" {
		as = m.myCall
	}
	if m.welcome.Version < 2 {
		if as != m.myCall {
			return nil, &Refused{Unsupported, "the modem speaks version 1 of the interface, which calls only as the station's own call sign"}
		}
		as = ""
	}
	m.mu.Lock()
	if m.err != nil {
		m.mu.Unlock()
		return nil, m.err
	}
	if m.sess != nil || m.dial != nil {
		m.mu.Unlock()
		return nil, ErrBusy
	}
	wait := make(chan dialed, 1)
	m.dial = wait
	m.mu.Unlock()

	if err := m.request(connectMsg(call, m.Bandwidth, as)); err != nil {
		m.mu.Lock()
		if m.dial == wait {
			m.dial = nil
		}
		m.mu.Unlock()
		return nil, err
	}
	// From here the modem owes us exactly one of Connected and Disconnected.
	select {
	case d := <-wait:
		if d.err != nil {
			return nil, d.err
		}
		return d.conn, nil
	case <-ctx.Done():
		// Take the call back. The modem still answers with one of the two.
		_ = m.request(abortMsg())
		if d := <-wait; d.conn != nil {
			d.conn.Close()
		}
		return nil, ctx.Err()
	}
}

// Listen has the modem answer stations that call. The listener's Accept
// returns each session as it opens; its Close stops the answering.
func (m *Modem) Listen() (net.Listener, error) {
	if err := m.request(listenMsg(true)); err != nil {
		return nil, err
	}
	m.mu.Lock()
	m.listening = true
	m.mu.Unlock()
	return &listener{m: m, closed: make(chan struct{})}, nil
}

type listener struct {
	m      *Modem
	once   sync.Once
	closed chan struct{}
}

func (l *listener) Accept() (net.Conn, error) {
	select {
	case c := <-l.m.incoming:
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	case <-l.m.done:
		return nil, l.m.err
	}
}

func (l *listener) Close() error {
	var err error
	l.once.Do(func() {
		close(l.closed)
		l.m.mu.Lock()
		l.m.listening = false
		l.m.mu.Unlock()
		err = l.m.request(listenMsg(false))
	})
	return err
}

func (l *listener) Addr() net.Addr { return l.m.addr(l.m.myCall) }

// Addr is a call sign as a network address.
type Addr struct{ Net, Call string }

func (a Addr) Network() string { return a.Net }
func (a Addr) String() string  { return a.Call }

func (m *Modem) addr(call string) Addr {
	if m.Network == "" {
		return Addr{"tincan", call}
	}
	return Addr{m.Network, call}
}
