# Plan: handlers that take a context

An actor's handler takes `ctx` and the request, as a gRPC server's method
does, instead of the process and the message:

```go
// v0.2
func (c *Counter) Sum(_ *proc.Process[proto.Message], _ proc.Msg[proto.Message], n *counterv1.Number) (*counterv1.Total, error)
// v0.3
func (c *Counter) Sum(ctx context.Context, n *counterv1.Number) (*counterv1.Total, error)
```

Of the 39 handler methods in the docs, `example/`, pubsub and groups, 24
never touched the process and 9 of the 20 given a message never touched it;
none built the message's context, so none saw the caller's deadline. The
change spans proc, actor, protoc-gen-braid and otel, then what depends on
them: example, leader, cron and the site's docs. This file lives at actor's
root until actor v0.3.0 is tagged, then is deleted; git keeps it.

## Status

Drafted 2026-12-08. Phases 1 to 5 are committed on each repository's
`ctx-first` branch, built against each other through a `go.work`. Phase 6,
the releases, waits for a go-ahead: a tag cannot be taken back once the
proxy has it.

## Decisions

| # | Decision | Consequence |
|---|---|---|
| D1 | A handler's `ctx` is `m.Context(p.Context())`: it carries the message's metadata and, for a call, the caller's deadline, and ends when the process is told to exit. `Init`, `HandleDown` and `HandleExited` get `p.Context()`; `Terminate` gets `context.WithoutCancel(p.Context())`, since the process's context has ended by then whenever it was told to exit | Work a handler does with `ctx` stops when nobody waits for it, and carries the trace without code to copy it. Cleanup in `Terminate` sets its own timeout |
| D2 | The signatures: `HandleMessage(ctx, msg M) error`, `HandleCall(ctx, req M) (proto.Message, error)`, `Init(ctx) error`, `Terminate(ctx, err)`, `HandleDown(ctx, proc.Down) error`, `HandleExited(ctx, proc.Exited) error`; a contract's call `Sum(ctx, *Number) (*Total, error)` and send `Add(ctx, *Number) error` | A call's signature is the one protoc-gen-go-grpc writes for the same rpc's server method: a gRPC method's body moves into a process unchanged |
| D3 | `Initializer`, `Terminator`, `DownHandler` and `ExitedHandler` lose their type parameter, which only `*proc.Process[M]` used. `Handler[M]` and `CallHandler[M]` keep it | A contract's handler embeds `actor.Initializer`, not `actor.Initializer[proto.Message]` |
| D4 | proc: `p.Context()` carries the process, and `proc.Self(ctx)` returns it as `*proc.Process[proto.Message]`, nil for a context of no process. `Process[M]` is one pointer, so this is a view of the same process, with no new type, and a `Caller`. Named for Erlang's `self()` | A handler reaches what it used `p` for: `proc.Self(ctx).Log()`, `.Monitor`, `.Spawn`, `.SetTrapExit`. A handler does not call its `Receive`, which belongs to the actor's loop |
| D5 | proc: `Msg.Context` carries the message's sender, `proc.Sender(ctx)`, the zero PID for a context of no message. One allocation, a context of proc's own holding the sender and the metadata, where `WithMetadata` made one only for a message with metadata | The log line of a stray message keeps its `from`. gen_server's `handle_cast` has no sender; a process that wants to answer one calls, or puts its PID in the message |
| D6 | An answer given later: `actor.Later(ctx)` returns the call `ctx` is handling as an `actor.Pending`, whose `Reply` answers it once, from any goroutine; `HandleCall` still returns `ErrNoReply`. `Later` of a context of no call gives a `Pending` whose `Reply` is `proc.ErrNotCall`. `Pending.Context(parent)` is the call's context over parent, for the work that answers it | The gate keeps `[]actor.Pending`, not `[]proc.Msg[M]` |
| D7 | `Workers.ReplyLater(ctx, fn func(ctx) (R, error))`: the actor and the call come from `ctx`. `fn`'s `ctx` is the call's context over the worker's, so `proc.Self` of it is the worker | `ReplyLater(p, m, fn)` and `fn`'s worker argument are gone |
| D8 | `Serve(h, call func(H, ctx, M) (proto.Message, error), message func(H, ctx, M) error)` | Only generated code calls `Serve`; protoc-gen-braid v0.3.0 writes the new form |
| D9 | A handler's `ctx` is its own: a call's ends when `HandleCall` returns, its caller's deadline or not, and a sent message's when the actor ends. What outlives the handler is a `Pending`, or a worker's `ctx` | As an `http.Request`'s context, and the same in a test as in production. A cancel per call only: one per sent message would lock the process's context for nothing a sender waits on |
| D10 | The wire does not change | Nodes of v0.2 and v0.3 share a cluster, so an application moves one service at a time |
| D11 | Calls keep `from`. protoc-gen-braid adds a stub bound to a caller: `CounterAt("worker").From(node)` is a `CounterStub`, whose methods take `ctx` and the request. `Stub`, not `Client`, which protoc-gen-go-grpc writes for a service of the same name; an rpc named `From` is refused | Additive. An HTTP handler or a struct holds a stub and calls `counter.Sum(ctx, n)`; a handler calls `CounterAt(node).Sum(ctx, proc.Self(ctx), n)` |
| D12 | proc: `braid.services/proc/procserver` runs a node on a gRPC server of its own: `Start(ctx, cfg, lis, opts...)` returns the started node and the `stop` that stops it, then the server. It takes the listener the program opened, so proc still opens none (I25); `WithServerOptions` and `WithServices` as `proctest` has. `procserver.Plaintext` is the `DialOptions` of a network without TLS | The 25-line helper written in 16 docs programs and `example/internal/node` is one call |
| D13 | proc: `Resolver` unset knows no peers, as `StaticResolver{}`; `Admit` unset refuses every inbound link, which the peer sees as `PermissionDenied`. `NewNode` still refuses a node with a `Resolver` or a `Membership` and no `Admit` (I19): its peers' replies come over their links to it, so its calls would wait out their deadlines | A node alone is `proc.NewNode(proc.Config{Name: "a"})`. A node with peers says who may link in |
| D14 | proc: `Hooks.OnContext(ctx, md) ctx` runs in `Msg.Context`, after the metadata is in; otel's `Hooks` sets it to extract the span handling the message | In a handler, `tracer.Start(ctx, …)` and any instrumented client called with `ctx` are children of the handling span, without `Extract` |
| D15 | Versions: proc v0.3.0 adds only, but is minor since `Hooks` gains a field, which its doc reserves for a minor release; otel v0.2.1 adds only; actor v0.3.0 and protoc-gen-braid v0.3.0 break, released together; leader's next release after v0.3.0 (whose notes are on its main, untagged) requires them; cron's release after v0.1.0, which its own session tags on proc v0.2.1, requires them, its code and API unchanged | Never tag a version not meant to exist, as the proxy keeps it |
| D16 | actor: `Run` and `Serve` panic for a method named as an optional interface's that takes a `*proc.Process` first, v0.2's form (I24) | A handler moved by halves, its `Init` still v0.2's, fails at spawn rather than never initializing; an embedded `list.List`'s `Init` is left alone |
| D17 | actor: `Children` answers once the supervisor has handled the exit of every running child whose process has gone (I25); proc: an exiting process answers `Node.Wait` after its other watchers (I43) | Getting started waits for the restart with `node.Wait` then `actor.Children`, where it retried on a timer |
| D18 | Docs: contracts with `tally.v1` where a page is about actors and a contract is what a reader would write: Contracts, Testing, the front page's caller. Pages whose subject is proc (Processes, Send and Call, Monitors, Nodes, Addresses, Discovery, Wire, Observability, OpenTelemetry, Inspect, Topics) keep their `Receive` loops, the layer they document; the walkthrough, Handlers, Workers, Supervisors and Singletons keep `Handler[M]` over wrapper types, the generic handler they teach, which leader's `Lease[S]` takes too | A raw process on a proc page is that page's subject, not incidental; a contract there would add a `.proto` and generated code to a page about links or names |

## Open questions

A question goes here with its default until decided and the phase that
settles it, and moves to the decisions once settled.

None is open.

## Phase 1: proc

`Self`, `Sender` and `Msg.Context`'s context (D4, D5); `Hooks.OnContext`
(D14); `Resolver` and `Admit` unset (D13); `procserver` (D12). Each with
its invariant, the tests that guard it, DESIGN's section and `CHANGES.md`.
Done when the gate passes, coverage is 100% for `.`, `./proctest` and
`./procserver`, and CI covers `./procserver`.

## Phase 2: actor and protoc-gen-braid

actor: D1 to D3 and D6 to D9, its tests, examples, README, DESIGN and
`CHANGES.md` with each interface before and after. protoc-gen-braid: the
handler, its dispatch and `Unimplemented` ctx-first, the stub (D11), the
README's program, DESIGN and `CHANGES.md`. Done when both gates pass with
coverage at 100%.

## Phase 3: otel

`Hooks` sets `OnContext` (D14), with a test that a span started from a
handler's `ctx` is the handling span's child. Done when its gate passes.

## Phase 4: what depends on actor

example (its handlers, `procserver` for `internal/node`, a stub for the
HTTP front), leader (its tests' and examples' handlers), cron (its
examples). groups, pubsub, inspect and etcd import no actor and stay.

## Phase 5: the docs

The site's Go module moves to the new APIs. Pages about raw processes
(Processes, Send and Call, Monitors) keep their `Receive` loops; the rest
declare contracts with `tally.v1`, not `wrapperspb`, as D18 narrows. A quoted snippet is
code a reader would write: the harness of a program (its `serve`, its
`show`, its `lines` channels) stays out of the quote, and `procserver`
replaces most of it. Getting started loses its `time.Sleep` retry.

## Phase 6: releases

proc v0.3.0, then actor and protoc-gen-braid v0.3.0, otel v0.2.1,
leader's release after v0.3.0, cron's after v0.1.0; example and the site's docs module move their pins.
Each by its `RELEASING.md`, after a go-ahead: each `go.mod` requires the
releases before it, and actor's `third_party` proc.proto is proc's.
