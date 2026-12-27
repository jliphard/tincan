package tincan

// The framing and the messages of the wire protocol (tincan.proto). The
// message types are generated from that file into the tincanpb package; this
// file turns them into the plainer types the rest of the client uses.

import (
	"errors"
	"fmt"
	"io"
	"math"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/jliphard/tincan/tincanpb"
)

// Every message on the wire is these two bytes, a 16-bit length, and that
// many bytes of Protocol Buffers.
const (
	magic0 = 0xD7
	magic1 = 0x52
)

// Version is the highest version of the interface this client speaks. It
// also works with a modem that speaks only version 1, without what version 2
// added: bandwidth, auxiliary call signs and the watch on the connection.
const Version = 2

// ErrorCode is why the modem refused a request.
type ErrorCode uint32

const (
	OK ErrorCode = iota
	WrongState
	BadArgument
	QueueFull
	Unsupported
)

func (e ErrorCode) String() string {
	switch e {
	case OK:
		return "ok"
	case WrongState:
		return "wrong state"
	case BadArgument:
		return "bad argument"
	case QueueFull:
		return "queue full"
	case Unsupported:
		return "unsupported"
	}
	return fmt.Sprintf("error %d", uint32(e))
}

// State is what the modem is doing.
type State uint32

const (
	Idle State = iota
	Calling
	Connected
	Closing
)

// Reason is why a session ended.
type Reason uint32

const (
	ClosedByHost Reason = iota
	ClosedByPeer
	TimedOut
	NoAnswer
	Aborted
)

func (r Reason) String() string {
	switch r {
	case ClosedByHost:
		return "closed by host"
	case ClosedByPeer:
		return "closed by peer"
	case TimedOut:
		return "timed out"
	case NoAnswer:
		return "no answer"
	case Aborted:
		return "aborted"
	}
	return fmt.Sprintf("reason %d", uint32(r))
}

// Welcome is the modem's answer to Hello.
type Welcome struct {
	Version    uint32
	Modem      string
	MaxPayload uint32
	QueueLimit uint32
	// From version 2 of the interface; zero or empty from an older modem.
	Bandwidths []uint32      // Hz, narrowest first
	Heartbeat  time.Duration // the modem says something at least this often
	AuxCalls   uint32        // auxiliary call signs it will take
	HostBuffer uint32        // bytes it holds for a host that is not reading
}

// Status is the modem's state, sent whenever it changes.
type Status struct {
	State     State
	Peer      string
	Listening bool
}

// Link is a measurement of the link, sent from time to time in a session.
type Link struct {
	SNR         float32 // dB in 3 kHz
	Level       uint32
	SendRate    float32 // bytes a second
	ReceiveRate float32
}

// Heard is a station heard on the frequency while idle.
type Heard struct {
	From string
	To   string
	SNR  float32
}

// Ended says how a session finished: byte counts both stations agree on.
type Ended struct {
	Peer      string
	Reason    Reason
	Delivered uint64 // bytes of ours the other station confirmed
	Lost      uint64 // bytes accepted from us and not confirmed
	Received  uint64 // bytes handed to us
}

// Events: which message a FromModem carried. The numbers are the field
// numbers in tincan.proto.
const (
	evWelcome      = 1
	evResult       = 2
	evStatus       = 3
	evConnected    = 4
	evData         = 5
	evProgress     = 6
	evDisconnected = 7
	evTransmit     = 8
	evLink         = 9
	evHeard        = 10
)

type result struct {
	id     uint32
	code   ErrorCode
	detail string
}

// event is one decoded FromModem; kind says which of the fields is set.
type event struct {
	kind      int
	welcome   Welcome
	result    result
	status    Status
	peer      string // connected
	incoming  bool   // connected
	bandwidth uint32 // connected
	called    string // connected
	data      []byte
	accepted  uint64 // progress
	delivered uint64 // progress
	ended     Ended
	transmit  bool
	link      Link
	heard     Heard
}

// Requests. Each returns a ToModem without its id, which frame fills in.

func helloMsg(client string, keepalive time.Duration) *pb.ToModem {
	return &pb.ToModem{Msg: &pb.ToModem_Hello{Hello: &pb.Hello{
		Version: Version, Client: client, KeepaliveS: uint32(keepalive / time.Second),
	}}}
}

func configureMsg(myCall string) *pb.ToModem {
	return &pb.ToModem{Msg: &pb.ToModem_Configure{Configure: &pb.Configure{MyCall: myCall}}}
}

func bandwidthMsg(hz uint32) *pb.ToModem {
	return &pb.ToModem{Msg: &pb.ToModem_Configure{Configure: &pb.Configure{BandwidthHz: hz}}}
}

func auxCallsMsg(calls []string) *pb.ToModem {
	return &pb.ToModem{Msg: &pb.ToModem_Configure{Configure: &pb.Configure{AuxCalls: &pb.AuxCalls{Calls: calls}}}}
}

func pingMsg() *pb.ToModem {
	return &pb.ToModem{Msg: &pb.ToModem_Ping{Ping: &pb.Ping{}}}
}

func listenMsg(on bool) *pb.ToModem {
	return &pb.ToModem{Msg: &pb.ToModem_Listen{Listen: &pb.Listen{Enabled: on}}}
}

func connectMsg(to string, bandwidth uint32, callAs string) *pb.ToModem {
	return &pb.ToModem{Msg: &pb.ToModem_Connect{Connect: &pb.Connect{To: to, BandwidthHz: bandwidth, CallAs: callAs}}}
}

func dataMsg(p []byte) *pb.ToModem {
	return &pb.ToModem{Msg: &pb.ToModem_Data{Data: &pb.Data{Payload: p}}}
}

func disconnectMsg() *pb.ToModem {
	return &pb.ToModem{Msg: &pb.ToModem_Disconnect{Disconnect: &pb.Disconnect{}}}
}

func abortMsg() *pb.ToModem {
	return &pb.ToModem{Msg: &pb.ToModem_Abort{Abort: &pb.Abort{}}}
}

func identifyMsg() *pb.ToModem {
	return &pb.ToModem{Msg: &pb.ToModem_Identify{Identify: &pb.Identify{}}}
}

// wrap puts the four-byte header in front of an encoded message.
func wrap(m proto.Message) ([]byte, error) {
	body, err := proto.MarshalOptions{Deterministic: true}.Marshal(m)
	if err != nil {
		return nil, err
	}
	if len(body) > math.MaxUint16 {
		return nil, errors.New("tincan: message too long")
	}
	out := []byte{magic0, magic1, byte(len(body) >> 8), byte(len(body))}
	return append(out, body...), nil
}

// frame encodes a request as the bytes to write, giving it its id.
func frame(id uint32, m *pb.ToModem) ([]byte, error) {
	m.Id = id
	return wrap(m)
}

// decode reads one FromModem. Fields it does not know are passed over, and a
// message of a kind it does not know comes back with kind zero, so a newer
// modem can say more than this client understands.
func decode(body []byte) (event, error) {
	var ev event
	var m pb.FromModem
	if err := proto.Unmarshal(body, &m); err != nil {
		return ev, fmt.Errorf("tincan: unreadable message: %w", err)
	}
	switch x := m.Msg.(type) {
	case *pb.FromModem_Welcome:
		ev.kind = evWelcome
		w := x.Welcome
		ev.welcome = Welcome{
			Version: w.GetVersion(), Modem: w.GetModem(), MaxPayload: w.GetMaxPayload(), QueueLimit: w.GetQueueLimit(),
			Bandwidths: w.GetBandwidthsHz(), Heartbeat: time.Duration(w.GetHeartbeatS()) * time.Second,
			AuxCalls: w.GetAuxCalls(), HostBuffer: w.GetHostBuffer(),
		}
	case *pb.FromModem_Result:
		ev.kind = evResult
		r := x.Result
		ev.result = result{r.GetId(), ErrorCode(r.GetError()), r.GetDetail()}
	case *pb.FromModem_Status:
		ev.kind = evStatus
		s := x.Status
		ev.status = Status{State(s.GetState()), s.GetPeer(), s.GetListening()}
	case *pb.FromModem_Connected:
		ev.kind = evConnected
		ev.peer, ev.incoming = x.Connected.GetPeer(), x.Connected.GetIncoming()
		ev.bandwidth, ev.called = x.Connected.GetBandwidthHz(), x.Connected.GetCalled()
	case *pb.FromModem_Data:
		ev.kind = evData
		ev.data = x.Data.GetPayload()
	case *pb.FromModem_Progress:
		ev.kind = evProgress
		ev.accepted, ev.delivered = x.Progress.GetAccepted(), x.Progress.GetDelivered()
	case *pb.FromModem_Disconnected:
		ev.kind = evDisconnected
		d := x.Disconnected
		ev.ended = Ended{d.GetPeer(), Reason(d.GetReason()), d.GetDelivered(), d.GetLost(), d.GetReceived()}
	case *pb.FromModem_Transmit:
		ev.kind = evTransmit
		ev.transmit = x.Transmit.GetOn()
	case *pb.FromModem_Link:
		ev.kind = evLink
		l := x.Link
		ev.link = Link{l.GetSnrDb(), l.GetLevel(), l.GetSendRate(), l.GetReceiveRate()}
	case *pb.FromModem_Heard:
		ev.kind = evHeard
		h := x.Heard
		ev.heard = Heard{h.GetFrom(), h.GetTo(), h.GetSnrDb()}
	}
	return ev, nil
}

// readFrame reads one message's body from r.
func readFrame(r io.Reader) ([]byte, error) {
	var head [4]byte
	if _, err := io.ReadFull(r, head[:]); err != nil {
		return nil, err
	}
	if head[0] != magic0 || head[1] != magic1 {
		return nil, errors.New("tincan: the other end is not speaking Tincan")
	}
	body := make([]byte, int(head[2])<<8|int(head[3]))
	if _, err := io.ReadFull(r, body); err != nil {
		return nil, err
	}
	return body, nil
}
