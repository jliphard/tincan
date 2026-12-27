# The Tincan wire protocol

**Status: version 2, built and tested against a simulated radio; still open to change.** One modem serves it so far: [Ratchet](https://github.com/jliphard/ratchet-hf), an experimental HF modem, with `--host-port`. It has been run by host programs through a simulated ionosphere only, never with a radio. One of those host programs is the Winlink client [Pat](https://github.com/la5nta/pat), on a working branch that uses the Go client in this repository to deliver messages between two stations. It is published so that people who write host programs and modems can say what is wrong with it while changing it is still cheap. The schema is [`tincan.proto`](tincan.proto). Please open an issue with comments.

The idea is not ours. Martin Hebnes Pedersen (LA5NTA), who wrote Pat, [asked](https://github.com/la5nta/pat/pull/589) for a host interface that carries protobuf messages over a single connection, with Meshtastic's as the example, so that the races between a command socket and a data socket go away. This document is an attempt at what he described.

A host program is whatever uses the modem: a Winlink client, a chat program, a file transfer tool. This document is about how such a program talks to the modem on the same computer.

## The problem with two sockets

HF modems have long offered hosts two connections: one for commands and status, one for data. Nothing orders what happens on one against what happens on the other, and every host carries workarounds for it.

- A host is told the session has ended on one socket while the last received bytes are still unread on the other.
- A host writes data on one socket and must wait for a buffer count on the other to learn that the modem has it.
- A host that asks to disconnect cannot be sure its queued data will be sent first, so it waits, guesses and falls back on a timeout.
- A status line and the event it describes can arrive in either order.

These are not faults in any one modem. They follow from splitting one conversation across two streams.

## The design

One connection carries one ordered stream of typed messages in each direction. Whatever order the modem sends things in is the order the host reads them in, so a session is always "connected, these bytes, disconnected" and can be nothing else.

The messages are Protocol Buffers, so a host in any language gets a generated client, and fields can be added later without breaking older programs.

- The connection is TCP to 127.0.0.1, port 7300 by default. The modem serves one host at a time and refuses a second.
- The host sends `ToModem` messages. The modem sends `FromModem` messages.
- Each message is preceded by four bytes: `0xD7`, `0x52`, and its length as a 16-bit unsigned integer, most significant byte first. A message is at most 4096 bytes.

A call to K7BBB with id 7 and five tries is 13 bytes of message behind the 4-byte prefix:

```
d7 52 00 0d   08 07 2a 09 0a 05 4b 37 42 42 42 10 05
```

## Version 2

Version 2 answers four things Martin Hebnes Pedersen asked for when he [proposed Tincan to the Mercury modem](https://github.com/Rhizomatica/mercury/issues/937), reading it as the author of a host:

- **Bandwidth**, as a standing setting, a per-call choice and a reported result ([Bandwidth](#bandwidth)).
- **More than one call sign** for a station that listens ([Auxiliary call signs](#auxiliary-call-signs)), and both stations named on every call ([Who is calling](#who-is-calling)).
- **Liveness**: each side can promise to keep talking, and be given up if it stops ([Liveness](#liveness)).
- **What happens when the host stops reading**, stated as a rule ([A host that stops reading](#a-host-that-stops-reading)).

Everything added is a new field or the one new message `Ping`, so the bytes of version 1 are unchanged. `Hello` states the highest version the host speaks and `Welcome` the version the connection will use, the lower of the two. On a version 1 connection neither side sends anything of version 2: the modem leaves the new fields of `Welcome` and `Connected` empty, passes over the new fields of requests as a version 1 modem would, and answers `Ping` with `UNSUPPORTED`. A version 2 host therefore works with a version 1 modem, without the four things above, and the reverse.

## Rules

These are the promises that make the interface worth having. An implementation that breaks one has a bug.

1. **One answer per request.** Every `ToModem` message carries an id and gets exactly one `Result` with that id, in the order the requests were sent. The `Result` is sent before any event the request causes.
2. **A session is bracketed.** `Connected` comes before the first `Data` of a session. `Disconnected` comes after the last. Nothing about a session follows its `Disconnected`.
3. **Disconnect means deliver, then leave.** After `Disconnect` the modem delivers everything it has accepted, then closes the session. The host does not wait or flush first. `Abort` is the other choice: leave now and report what was lost.
4. **The modem says what happened to the bytes.** `Progress` counts the bytes accepted from the host and the bytes the other modem has acknowledged. `Disconnected` gives the final counts, with the bytes that were lost, and its counts are the ones to keep: they rest on a checksum, where an acknowledgement is eight tones that can now and then be misheard. When the modems find that an acknowledgement was false they send the bytes again, and `Progress.delivered` steps back until they are through.
5. **Received bytes are in order, complete and not repeated.** A `Data` message from the modem continues exactly where the previous one ended.
6. **The first message is `Hello`,** answered by `Welcome` with the version both sides will use, which is the lower of the two they speak. A modem that receives anything else first closes the connection. It also closes the connection on bytes that are not a message, or a message longer than 4096 bytes.

## Flow control

A single stream has one hazard: if data could pile up in it, an `Abort` sent behind the pile would wait its turn. So data is paced by messages and never by a full socket.

`Welcome` states the modem's queue limit, 16384 bytes not yet acknowledged, and the largest payload, 2048 bytes. A `Data` message that would exceed the limit is refused whole, with `QUEUE_FULL`, and the host offers it again after the next `Progress`. The modem always reads its socket promptly, so a command is never stuck behind data.

A host that wants a progress bar or a "flushed" signal has both in `Progress`: the transfer is complete when `delivered` equals `accepted`.

Writing the example host showed how this is to program against. The sending loop is ten lines: offer a piece, and on `QUEUE_FULL` read events until a `Progress` arrives, then offer it again. One thing is easy to get wrong. The `Result` for a `Data` message comes before the `Progress` that counts it, as rule 1 requires, so at the moment a host reads a `Result` the last `Progress` it holds can be one message behind. A host that needs to know how much the modem has accepted should add up its own `OK` results and not read it from `Progress`. Our own test made this mistake first.

### A host that stops reading

The rules above keep data from piling up on the way to the modem. On the way to the host nothing can be refused: what the other station sent has arrived. If the host stops reading, the `Data` it has not read holds back the `Status` and `Disconnected` behind it, and that cannot be helped on one stream. What the modem must not do is wait for the host. So:

- The modem never blocks on the socket. Its radio timing does not depend on the host reading.
- It holds what the host has not read, up to the number of bytes in `Welcome.host_buffer`. For Ratchet that is 4 MiB, hours of an HF link.
- Past that it closes the connection and does what it does for any host that has gone: aborts the session or call and stops listening.

Bytes the modem has handed to the socket count as received, and the other station is told so. A host that dies with data unread has lost that data, as it would have a moment later with the data read.

The other design is for the host to grant the modem room for received data, so that a host reading slowly slows the other station down. Version 2 leaves it out on purpose:

- A modem that repeats until acknowledged has one way to slow the other station, which is to withhold acknowledgements. To the other station that is a failing link, and it ends in a timeout.
- It adds a way to hang: a host that forgets to grant room stalls the session.
- HF is slow. A host megabytes behind is broken, not slow.
- The two-socket interfaces hosts use today have no such control.

A modem that can truly hold the other station back, without it looking like a failure, would be a reason to add it.

## Call signs

Every call sign in the interface, `my_call`, each of `aux_calls`, `to` and `call_as`, is 3 to 10 characters from A-Z, 0-9, `/` and `-`, counting any suffix. Lower case is accepted and made upper. Anything else is refused with `BAD_ARGUMENT`.

Ten is a decision, not an oversight. An ordinary amateur call sign is at most seven characters, which leaves room for `-T` or an SSID up to `-15`, and ten is what a modem can carry in a short, heavily protected control frame without giving up robustness. What does not fit is a call sign with a portable prefix, such as `VP2E/W6AAA`, once a suffix is added, or a tactical address longer than ten characters. A host that has one of those uses the plain call sign for the link and keeps the longer form for what it sends over it.

A modem whose own frames carry fewer characters refuses what it cannot carry, the same way.

## Bandwidth

`Welcome.bandwidths_hz` lists the bandwidths the modem can use, in Hz and narrowest first, as the modem names them. Mercury would list 500, 2300 and 2750; Ratchet lists 1900, the only one it has.

`Configure.bandwidth_hz` is the widest the station may use. It is a standing setting, because a station that listens needs it before anyone calls. `Connect.bandwidth_hz` asks for a different widest for one call. Either must be a value from the list, or the request is refused with `BAD_ARGUMENT`.

The two modems may settle on less than was asked for. `Connected.bandwidth_hz` is what they settled on, and the only place a host should take the session's bandwidth from.

## Auxiliary call signs

`Configure.aux_calls` gives further call signs the station answers to besides `my_call`, as a Winlink gateway or a listening Pat needs. `Welcome.aux_calls` is how many the modem takes; zero means it takes none. The list is replaced whole each time it is sent, an empty list clears it, and a `Configure` without the field leaves it alone. That is why it is a message holding a list and not a bare list, which could not tell "none" from "not mentioned".

## Who is calling

On a version 2 connection every `Connect` names both stations: `to`, and `call_as`, the call sign the call is made under. A `Connect` without `call_as` is refused with `BAD_ARGUMENT`. Usually it is `my_call`, but a host may call as something else for one session, as Pat does when it adds `-T` for a radio-only Winlink session, and the modem does not need to have been told of it beforehand. Naming it on every call, as VARA's host interface does, leaves nothing to a default that host and modem might see differently.

Three things follow, and none of them is the modem's to check:

- The station identifies under that call sign for the session. Whether it may is the operator's business, as it is for `my_call`.
- Calling as a call sign does not make the station answer to it. If the other station is to call it back, it belongs in `aux_calls` as well.
- It is a call sign like any other, and the limit in [Call signs](#call-signs) includes its suffix.

On a version 1 connection there is no `call_as` and every call is made as `my_call`.

`Connected.called` is the call sign the station has in the session: for a call it answered, the one the other station called; for a call it made, the one it was made as. A modem answers, identifies and says goodbye under that call sign for the session, so the auxiliary call signs must be ones the station may identify with.

## Liveness

A TCP connection keeps its order but does not say when the other end has hung without closing. Each side may therefore make a promise in its first message, and be held to it:

- **The modem's heartbeat.** `Welcome.heartbeat_s` promises that the modem says something at least that often: its `Status` again if nothing else. A host that hears nothing for three intervals may close the connection and treat the modem as gone. This is the one case in which `Status` is sent without a change.
- **The host's keepalive.** `Hello.keepalive_s` promises that the host sends something at least that often: `Ping` if it has nothing else to say. A modem that hears nothing for three intervals treats the host as gone, exactly as if the connection had closed: it aborts the session or call and stops listening. A hung host program then cannot leave a transmitter in a session.

Zero is no promise, and the other side waits for ever. `Ping` is answered with a `Result` like any request, in any state, and is also how a host asks whether the modem is still there.

## A session, message by message

```
host                                 modem
Hello{version 2, "example 1.0"}  ->
                                 <-  Welcome{version 2, "ratchet-modem 0.6", max_payload 2048, queue_limit 16384,
                                             bandwidths_hz [1900], heartbeat_s 10, aux_calls 4}
                                 <-  Result{id 1, OK}
                                 <-  Status{IDLE}
Configure{my_call "W6AAA"}       ->
                                 <-  Result{id 2, OK}
Connect{to "K7BBB"}              ->
                                 <-  Result{id 3, OK}
                                 <-  Transmit{on}
                                 <-  Status{CALLING, peer "K7BBB"}
                                 <-  Transmit{off}
                                 <-  Heard{from "K7BBB", to "W6AAA", 6.5 dB}
                                 <-  Connected{peer "K7BBB", bandwidth_hz 1900, called "W6AAA"}
                                 <-  Status{CONNECTED, peer "K7BBB"}
Data{1200 bytes}                 ->
                                 <-  Result{id 4, OK}
                                 <-  Progress{accepted 1200, delivered 0}
                                 <-  Progress{accepted 1200, delivered 435}
                                 <-  Link{snr 6.5 dB, level 4, ...}
                                 <-  Data{310 bytes}
                                 <-  Progress{accepted 1200, delivered 1200}
Disconnect{}                     ->
                                 <-  Result{id 5, OK}
                                 <-  Status{CLOSING, peer "K7BBB"}
                                 <-  Disconnected{peer "K7BBB", CLOSED_BY_HOST, delivered 1200, lost 0, received 310}
                                 <-  Status{IDLE}
```

An incoming call looks the same from `Connected` on, with `incoming` set, after the host has sent `Listen{enabled}`. `Transmit` messages come with every transmission and are left out above after the first pair.

## What else the modem does

- A request that cannot be done is answered with an error and changes nothing. `WRONG_STATE` covers `Data` with no session or after `Disconnect`, `Connect` during a session or a call, `Configure` outside the idle state, and `Listen` or `Connect` before a call sign is set. `BAD_ARGUMENT` covers a malformed call sign, a payload over the limit, and settings out of range. A request this version does not know gets `UNSUPPORTED`.
- `Disconnect` during a call is refused: there is no session yet. `Abort` cancels the call, and the host is told `Disconnected` with reason `ABORTED`.
- `Abort` in a session sends one goodbye and leaves. If the other station answers, its answer says how many bytes it has, and `Disconnected.delivered` is that figure. If the answer is lost, `delivered` is the last figure the other station confirmed, which can be less than what arrived.
- After a session the station is idle and still listening, if it was. The same connection can carry any number of sessions.
- When the host's connection closes, the modem aborts whatever session or call is open and stops listening. The call sign and settings stay. A host that connects while the station is still saying that goodbye sees `Status{CLOSING}` and then `Status{IDLE}`, and nothing else about the session.
- `Heard` reports every control frame the modem decodes, whoever it is addressed to. `Link` follows each data transmission received in a session, and its rates are bytes per second over the last minute of the session.
- `Status` is sent when the state, the other station or the listening flag changes, and otherwise only as the heartbeat of [Liveness](#liveness).

## What the host does not need to know

- **Whose turn it is.** HF links are half duplex, and older interfaces expose which station is sending. Here the host writes when it has something to say and reads what arrives. The modems arrange the turns.
- **Speed levels, repeats and margins.** They are reported in `Link` for display and can be ignored.
- **Identification.** The modem identifies at the start, at the end and at least every ten minutes without being asked. `Identify` exists for a host that wants one sent now.

## Keying the transmitter

`Transmit{on}` arrives a set time before the first audio, 50 ms unless configured otherwise, and `Transmit{off}` when the last audio has gone to the sound device. A host that controls the radio keys it on these. A later version of the modem may key the radio itself, and will then still send them for display.

The lead can be set up to 1000 ms. The modems answer each other 200 ms after a transmission ends, so a lead of up to about 200 ms costs nothing and a longer one delays every answer by the difference. Leads of 50 and 300 ms are tested: the first sample of every transmission comes at least that long after the modem decides to send. What is measured there is the modem's own sample count. The time a message takes to cross the socket and reach a radio is not, and nothing has keyed a real transmitter yet.

## For readers who know ARDOP's interface

| ARDOP host interface | Here |
|---|---|
| `INITIALIZE`, `VERSION` | `Hello`, `Welcome` |
| `MYCALL` | `Configure.my_call`, `Configure.aux_calls` |
| `LISTEN TRUE` | `Listen{enabled}` |
| `ARQCALL call n` | `Connect{to, tries, bandwidth_hz, call_as}` |
| `ARQTIMEOUT` | `Configure.link_timeout_s` |
| data socket, host to modem | `Data` |
| `BUFFER n` | `Progress` |
| `DISCONNECT` | `Disconnect` (delivers first) |
| `ABORT` | `Abort` |
| `CONNECTED call bw` | `Connected{peer, bandwidth_hz, called}` |
| `DISCONNECTED` | `Disconnected`, with a reason and counts |
| `NEWSTATE` | `Status` |
| `PTT TRUE`, `PTT FALSE` | `Transmit` |
| `SENDID` | `Identify` |
| `ARQBW` | `Configure.bandwidth_hz` |
| `FECMODE`, `PROTOCOLMODE` | none: there is no unconnected mode yet |
| `STATE ISS`, `IRS`, `BREAK` | none: turn-taking is the modem's business |

## Other modems

Tincan was written for Ratchet, and nothing else speaks it yet; version 2 is the first change made for another modem's sake. Most of it is not about Ratchet: calling, answering, sending bytes, learning what became of them, and leaving are the same for any modem that holds a connection between two stations. The parts that are Ratchet's own are few.

- `Link.level` is Ratchet's speed level, 0 to 10. Another modem would report its own figure or leave it at zero.
- A call sign is 3 to 10 characters from A-Z, 0-9, `/` and `-`, suffix included. See [Call signs](#call-signs).
- The limits in `Welcome` and the defaults in `Configure` are Ratchet's. A host should read the limits from `Welcome` and not assume them.
- There is no unconnected mode, because Ratchet has none. Bandwidth came in with version 2, when a modem with three of them was proposed.

A host passes over fields and messages it does not know, and a modem answers a request it does not know with `UNSUPPORTED`. So a modem can add to the protocol without breaking hosts written before it. How modem-specific additions should be numbered and named so that two modems do not collide is not settled; it is question 7 below. If you are thinking of using Tincan for another modem, please open an issue first. We would rather change it with you than have you work around it.

## Questions we would like answered

1. Is `Progress` enough to replace buffer counts and flush logic in a real host, or is something still missing?
2. Should the host be able to set the radio frequency through the modem, or is that better left entirely to the host?
3. Is a busy-channel indication needed before calling, and in what form?
4. Is TCP on the local machine the right carrier, or would a Unix socket, or the modem's standard input and output, serve hosts better?
5. Should a second, read-only connection be allowed for a monitor or a status display?
6. Is there anything a Winlink session needs that is not here?
7. How should a modem add messages and fields of its own? One proposal: field numbers from 100 up, in every message, are left to the modem, and `Welcome.modem` says whose they are.

## Running it

The modem is in the [Ratchet repository](https://github.com/jliphard/ratchet-hf). From its `modem` folder:

```
cargo build --release
target/release/ratchet-channel --port 7355 --snr 10 --doppler 0.5 --realtime &
target/release/ratchet-modem --host-port 7300 --station 0 --channel 127.0.0.1:7355 &
target/release/ratchet-modem --host-port 7301 --station 1 --channel 127.0.0.1:7355 &
```

That is two stations and a simulated ionosphere between them, each modem waiting for a host program. `--realtime` matters here: host programs live in real time, so the simulated radio has to as well.

Then, from this repository, with any two files:

```
go run ./cmd/tincan-pipe -addr localhost:7301 -mycall K7BBB -send theirs.txt -recv got-from-w6.txt &
go run ./cmd/tincan-pipe -addr localhost:7300 -mycall W6AAA -call K7BBB -send mine.txt -recv got-from-k7.txt
```

The Ratchet repository also has a host in about 220 lines of Python, [`ratchet_host.py`](https://github.com/jliphard/ratchet-hf/blob/main/modem/host-example/ratchet_host.py).

## How it is tested

- The Ratchet modem encodes and decodes these messages with its own code, to stay free of outside dependencies. Its `cargo test` checks that code against 70 messages written by the standard Protocol Buffers library for Python: it must write the same bytes and read them back. It also checks that fields and requests from a later version are skipped, and that damaged input is refused.
- In the Ratchet repository, [`host_test.py`](https://github.com/jliphard/ratchet-hf/blob/main/modem/host-example/host_test.py) drives two modems from outside with the standard library and checks each rule above on every message as it arrives: bad openings, a second host, every refusal, a call nobody answers, a cancelled call, 24000 bytes one way against a full queue with 5000 the other, `Disconnect` with 3000 bytes still queued, a second session cut short by `Abort`, and a host that vanishes in mid-session. For version 2 it checks that a version 1 host is offered nothing new, then bandwidths accepted and refused, sessions under an auxiliary call sign and under the station's own, a call made as an auxiliary call sign and as one with a suffix that was never registered, a call refused for not saying who is calling, a cleared auxiliary call sign going unanswered, the modem's heartbeat, and a host dropped for breaking its keepalive. It takes about three minutes in real time. With `--fast` the simulated radio runs ahead of the clock and it takes a few seconds; run that way it passed on 30 different fading sequences.
- The Go client here is generated from `tincan.proto` by the standard tool. `go test -race ./...` runs it against a scripted modem of each version, and checks the bytes it writes and reads against the same reference messages the modem's tests use.
- With the Go client, two copies of Pat have exchanged Winlink messages through two Ratchet modems at 14 and 6 dB in the simulated ionosphere, including a call nobody answers, a transfer aborted halfway and sent again, and a modem restarted under a listening Pat.

## What it depends on

The Go client depends on `google.golang.org/protobuf` and nothing else. The Ratchet modem keeps its rule of no outside dependencies by encoding these few messages by hand, checked against the standard library's output as described above.
