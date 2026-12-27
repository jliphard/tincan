# Tincan

One connection between a host program and a radio modem.

A tin-can telephone is two ends and one string. HF modems have long given their host programs two: one socket for commands and status, another for data, with nothing to say in what order things on one happened relative to the other. Every host carries workarounds for that. Tincan is one TCP connection carrying typed messages in a single ordered stream, so a session is always "connected, these bytes, disconnected" and can be nothing else.

The idea is not ours. Martin Hebnes Pedersen (LA5NTA), who wrote the Winlink client [Pat](https://github.com/la5nta/pat), [asked](https://github.com/la5nta/pat/pull/589) for a host interface carrying protobuf messages over a single connection, as Meshtastic does. This is an attempt at what he described.

**It is an experiment.** One modem speaks it, [Ratchet](https://github.com/jliphard/ratchet-hf), and it has only been run through a simulated ionosphere. It may change.

## What is here

- [`SPEC.md`](SPEC.md): the protocol, its rules, and the questions still open.
- [`tincan.proto`](tincan.proto): the messages.
- A Go client, in this folder, with its message types generated from `tincan.proto` into [`tincanpb`](tincanpb).
- [`cmd/tincan-pipe`](cmd/tincan-pipe): a small program that sends a file each way, for trying the client against a modem.

## The Go client

```go
m, err := tincan.Open(ctx, "localhost:7300", "W6AAA")
if err != nil { ... }
defer m.Close()

conn, err := m.DialContext(ctx, "K7BBB")   // a net.Conn
if err != nil { ... }
conn.Write(message)
err = conn.Close()   // delivers what was written first; an error if any of it was lost
```

To answer calls instead, `m.Listen()` returns a `net.Listener`.

What a session gives beyond `net.Conn`:

- `Close` asks the modem to deliver everything written and then disconnect. It returns once the modem has said how the session ended, and returns an error if any bytes were not delivered. There is no need to flush first and no timeout to choose.
- `Flush` waits until the other station has confirmed everything written.
- `TxBufferLen` is the number of bytes written and not yet confirmed.
- `Ended` gives the modem's own account: why the session ended, and the bytes delivered, lost and received.
- Cancelling the context given to `DialContext` takes the call back.
- `Modem.Abort` ends a call or a session at once.

From version 2 of the interface:

- `Welcome().Bandwidths` lists what the modem can use. `SetBandwidth` sets the widest for calls made and answered, `Modem.Bandwidth` the widest for calls made, and a session's `Bandwidth` says what the two modems settled on.
- `SetAuxCalls` gives further call signs to answer to. A session opened by a call to one of them has it as its `LocalAddr`.
- Every call says who is calling. That is the station's own call sign unless `Modem.CallAs` is set, or `DialAs` names another for one call, as a host does that adds a suffix for one kind of session.
- The client keeps the connection watched without being asked: it sends a `Ping` when it has been quiet for half of `Keepalive` (15 seconds unless changed before `Open`), and ends the connection with `ErrSilent` if the modem misses three of the heartbeats it promised.

The client speaks version 2 and still works with a modem that speaks only version 1, where those three are refused or simply absent.

## Try it

[Running it](SPEC.md#running-it) in the specification starts two Ratchet modems with a simulated ionosphere between them and sends a file each way.

## Tests

```sh
go test -race ./...
```

They run against a scripted modem, so they need no radio and no modem program.

## Changing the messages

Edit `tincan.proto`, then run `./generate.sh`, which needs `protoc` and `protoc-gen-go`. The generated file is committed, so using the client needs neither.

## Licence

MIT. See [LICENSE](LICENSE).
