# Changes

Each release says what broke and how to move, what was added, and what was
fixed. A change to `braid.actor.v1`, the messages supervisors are called
with, says whether nodes of the last release and the new one can call each
other's supervisors.

## v0.7.0 (2026-12-20)

The supervisor messages in `braid.actor.v1` are unchanged. Nodes on v0.6.0
and v0.7.0 can call each other's supervisors.

Requires [proc v0.7.0](https://github.com/braid-services/proc/releases/tag/v0.7.0),
whose wire is v0.6.0's, and whose `Receive` reports an exit before queued
mail. actor's API is v0.6.0's, and code builds as it did.

```sh
go get braid.services/actor@v0.7.0
```

### Breaking

- An actor told to exit handles nothing more of what it has queued: once the
  handler that is running returns, `Terminate` runs. Queued messages become
  dead letters, and queued calls fail with `proc.ErrNoProc`. It used to handle
  them first, with a `ctx` that had ended. This holds for an actor that
  `StopChild`, a group restart or its supervisor's end stops, for `Exit`, for
  the exit of a process it is linked to unless it traps exits, and for
  `Node.Stop`. To have what is queued handled first, send the actor a message
  its handler answers with `ErrStop`, which a supervisor takes as a normal
  end: it restarts a permanent child, and no other.

### Fixed

- A supervisor told to exit while it waits for a child to stop handles
  nothing that came meanwhile. It used to answer those calls first, and a
  `StartChild` among them started a child only to stop it.
- Calls to a supervisor that was told to exit are answered `ErrBusy` within
  100ms while it stops its children, however many it has. They used to wait
  until one child had taken 100ms to stop, or else for the supervisor's end.
- A supervisor refusing a call from a node it has no link to no longer waits
  for the dial before it goes on stopping its children.

## v0.6.0 (2026-12-16)

The supervisor messages in `braid.actor.v1` are unchanged. Nodes on v0.5.0
and v0.6.0 can call each other's supervisors.

Requires [proc v0.6.0](https://github.com/braid-services/proc/releases/tag/v0.6.0).
Its wire is compatible with v0.5.0, but `proc.Info` now contains a slice.
Compare individual fields and use `proc.PID` rather than `proc.Info` as a map key.

```sh
go get braid.services/actor@v0.6.0
```

### Added

- `ChildInstance` builds a process function and spawn options once per
  child, so copies of a spec can keep separate state across restarts.

### Changed

- A failed `Supervise` waits for rollback and release of its name. Specs
  are checked down the tree before startup. `ChildSupervisor` copies its
  children and factories. Use zero for the default restart window, not a
  negative `Within`, which is now refused.
- Group restarts respect a child's exit reason even when its `Down` is
  late. Slow retries stop on supervisor exit. Mailbox traffic no longer
  postpones shutdown indefinitely, and a slow stop answers calls held
  for a `Down` with `ErrBusy`.
- `Terminate` sees an exit requested during a handler, and call contexts
  end before the reply is sent. A panicking spawn hook no longer lets a
  worker run without a place.

## v0.5.0 (2026-12-12)

For braid.services/proc v0.5.0, whose wire is new: a cluster moves to it all
at once. actor's API and the messages of `braid.actor.v1` are v0.4.0's, and
code builds as it did.

```sh
go get braid.services/actor@v0.5.0
```

### Breaking

- Requires braid.services/proc v0.5.0. proc v0.5.0 changed the wire: a node
  of proc v0.5 and one of an earlier release refuse each other's links. Stop
  the cluster and start it again on v0.5, or start v0.5 nodes as a cluster
  of their own and move the work to it. [proc's
  notes](https://github.com/braid-services/proc/blob/v0.5.0/CHANGES.md#v050-2026-12-12)
  list what else it breaks.
- `actor.proto` imports `PID` from `braid/proc/v1/pid.proto`, where proc
  v0.5.0 moved it: a program that compiles `actor.proto` itself gives that
  file too. The messages are as they were.

### Fixed

- With actor v0.4.0 and proc v0.5.0, a gRPC reflection client cannot resolve
  `actor.proto`'s descriptor. With v0.5.0 of both it can.

## v0.4.0 (2026-12-10)

For braid.services/proc v0.4.1, whose wire is v0.4.0's: a cluster moves
to it all at once. actor's API and `braid.actor.v1` are v0.3.0's, and
code builds as it did. From this release, actor's minor version is
proc's.

```sh
go get braid.services/actor@v0.4.0
```

### Breaking

- Requires braid.services/proc v0.4.1. proc v0.4.0 changed the wire: a
  node of proc v0.4 and one of an earlier release refuse each other's
  links. Stop the cluster and start it again on v0.4, or start v0.4
  nodes as a cluster of their own and move the work to it, as [proc's
  notes](https://github.com/braid-services/proc/blob/v0.4.0/CHANGES.md#v040-2026-12-10)
  say.

## v0.3.0 (2026-12-09)

Handlers take a context and the message, as a gRPC server's methods do,
where they took the process and the `Msg`. `braid.actor.v1` is v0.2.0's:
nodes of v0.2.0 and v0.3.0 call each other's supervisors, so a cluster
moves one service at a time.

```sh
go get braid.services/actor@v0.3.0
```

### Breaking

- Requires braid.services/proc v0.3.0, for `proc.Self` and `proc.Sender`.
- Each handler method takes `ctx` and the message's body:

  | v0.2 | v0.3 |
  |---|---|
  | `HandleMessage(p *proc.Process[M], m proc.Msg[M]) error` | `HandleMessage(ctx context.Context, msg M) error` |
  | `HandleCall(p *proc.Process[M], m proc.Msg[M]) (proto.Message, error)` | `HandleCall(ctx context.Context, req M) (proto.Message, error)` |
  | `Init(p *proc.Process[M]) error` | `Init(ctx context.Context) error` |
  | `Terminate(p *proc.Process[M], err error)` | `Terminate(ctx context.Context, err error)` |
  | `HandleDown(p *proc.Process[M], d proc.Down) error` | `HandleDown(ctx context.Context, d proc.Down) error` |
  | `HandleExited(p *proc.Process[M], e proc.Exited) error` | `HandleExited(ctx context.Context, e proc.Exited) error` |

  `Initializer`, `Terminator`, `DownHandler` and `ExitedHandler` lose
  their type parameter. To move, `m.Body` is the message argument, and
  what used `p` uses `proc.Self(ctx)`: `proc.Self(ctx).Log()` (or
  `actor.Log(ctx)`), `.Monitor`, `.Spawn`, `.SetTrapExit`, and as the
  `Caller` of a send. `m.From` is `proc.Sender(ctx)`; `m.Context(p.Context())`
  is `ctx` itself.
- A call answered later: keep `actor.Later(ctx)`, a `Pending`, and answer
  it with its `Reply`, where `HandleCall` kept `m` for `m.Reply`. It still
  returns `ErrNoReply`. `Pending.Context(parent)` is the call's context
  over parent, where the handler built `m.Context(parent)`.
- `Workers.ReplyLater(ctx, fn)` takes the handler's `ctx`, where it took
  `p` and `m`, and `fn` takes only a `ctx`, whose `proc.Self` is the worker
  it took.
- `Run` and `Serve` panic for a handler with a method named `Init`,
  `Terminate`, `HandleDown`, `HandleExited` or, for `Run`, `HandleCall`,
  that takes a `*proc.Process` first (I24): one left with v0.2's
  signature would compile and never be called. A method of one of those
  names taking anything else, an embedded `list.List`'s `Init` say, is
  left alone.
- `Serve`'s `call` and `message` take `(h, ctx, msg)`. Only
  protoc-gen-braid's code calls it: regenerate with protoc-gen-braid
  v0.3.0.

### Added

- A handler's `ctx` is the message's context over the actor's (I23): the
  message's metadata, a call's deadline, and its end when the actor is
  told to exit; a call's also ends as `HandleCall` returns. It used to be built by the handler, and mostly was not.
- `Later` and `Pending`, above; `Log(ctx)`, the actor's logger, or
  `slog.Default()` for a context of no process, as a test may give a
  handler.
- `Children` answers once the supervisor has handled the exit of every
  running child whose process has gone (I25): once proc's `Node.Wait` on
  a child returns, `Children` lists what replaced it, where it could list
  the gone process as running.

## v0.2.0 (2026-12-08)

For braid.services/proc v0.2.0, whose `Hooks` is a struct of funcs.
actor's API and `braid.actor.v1` are v0.1.1's: nodes of v0.1.1 and v0.2.0
call each other's supervisors.

```sh
go get braid.services/actor@v0.2.0
```

### Breaking

- Requires braid.services/proc v0.2.1. proc v0.2.0 made `Hooks` a struct of funcs
  and removed `NopHooks` and `JoinHooks`: code that implements proc's
  `Hooks`, or uses either, moves as
  [proc's notes](https://github.com/braid-services/proc/blob/v0.2.0/CHANGES.md#v020-2026-12-08)
  say.

## v0.1.1 (2026-12-05)

```sh
go get braid.services/actor@v0.1.1
```

### Fixed

- `Serve` panics at once for a nil `call` or `message`, which its doc
  said neither may be, as `Run` does for a `CallsOnly` handler without
  `HandleCall`. With a nil `call` the actor panicked at its first call,
  with a nil `message` at its first message. Code that passed a nil
  function for what its actor never received ran, and now panics: pass a
  `call` that answers an error, or a `message` that drops what it is
  given.

## v0.1.0 (2026-12-05)

The first release of `braid.services/actor`: a handler loop in the style of
`gen_server`, supervisors that start children and restart what fails, and
workers that answer calls while the actor goes on, over
braid.services/proc.

It is pre-1.0: a minor release may break the API or the wire, and its notes
say how to move. It requires proc v0.1.0.

```sh
go get braid.services/actor@v0.1.0
```

[pkg.go.dev/braid.services/actor](https://pkg.go.dev/braid.services/actor)
has the API, [docs/DESIGN.md](docs/DESIGN.md) why each part is as it is,
and [docs/INVARIANTS.md](docs/INVARIANTS.md) what the package promises.

### Coming from floatdrop/grpcproc v0.17.0

The package is `github.com/floatdrop/grpcproc/actor` at v0.17.0, moved onto
proc. To move:

- Import `braid.services/actor` for `github.com/floatdrop/grpcproc/actor`,
  and braid.services/proc for grpcproc, whose own moves
  [its notes](https://github.com/braid-services/proc/blob/v0.1.0/CHANGES.md)
  list. The messages supervisors are called with, `actorv1`, are
  `braid.services/actor/proto/braid/actor/v1` for
  `github.com/floatdrop/grpcproc/proto/grpcproc/actor/v1`, and a `.proto`
  that imports them imports `braid/actor/v1/actor.proto` for
  `grpcproc/actor/v1/actor.proto`.
- `StartChildFrom` takes no options and returns no `Ref`:
  `pid, err := actor.StartChildFrom(ctx, p, sup, factory, arg)`. For what
  `WithMonitor` did, call `p.Monitor(pid)` after it, and `p.Link(pid)` for
  `WithLink`; on `ErrAlreadyStarted` too, which returns the running child.
  `StartOption`, `WithMonitor` and `WithLink` are gone. The watch is now
  placed by the caller once the supervisor has answered, not by the
  supervisor with the start, as proc's calls no longer carry a watch: a
  child that has exited by the time the watch reaches it is `Down{noproc}`,
  or an exit signal with `noproc`, not its reason.
- A `proc.WithName` among a child's options is overridden by its
  `ChildSpec`'s `Name`, which the supervisor knows the child by: give the
  name to `Child`, `ChildFunc` or `ChildSupervisor` instead. A `Child` or
  `ChildFunc` named only by its options was taken for anonymous, so one
  that outlived its `Shutdown` was not waited for, and its restart failed
  on the name.
- `ErrAlreadyStarted`'s text no longer names `StartChild`, as
  `StartChildFrom` returns it too; match it with `errors.Is`.
- Supervisors are called with `braid.actor.v1` messages, not
  `grpcproc.actor.v1`, so a node of grpcproc cannot call a supervisor of
  this package, nor the other way: proc's nodes and grpcproc's do not share
  a cluster in any case.

### Added

- `Serve(h, call, message)` runs `h` as `Run` runs a `Handler`, with its
  calls handed to `call` and what is sent to it to `message`: the
  dispatch protoc-gen-braid writes for a contract, whose handler interface
  `h` implements, and which its `Run<S>` hands to `Serve`. `h` needs no
  `HandleCall` or `HandleMessage`, and `Serve` calls neither if it has
  them; its `Init`, `Terminate`, `HandleDown` and `HandleExited` run as
  under `Run`.

### Fixed

- A `ChildSpec` whose `Name` is changed after it is built, a factory's copy
  of a template say, is registered under its new name. It was registered
  under the name it was built with, while the supervisor knew it by the new
  one.
- A `StartChild` or `StartChildFrom` of the name of a child added by
  `StartChild`, or stopped by `StopChild`, whose old process holds the name
  past its `Shutdown`, is answered `ErrBusy`, to make again once that
  process has exited. After `StopChild` it was refused as a second child
  of the name, which `Children` no longer listed.
- A `StartChild` or `StartChildFrom` that would add a child while a
  restart waits for an old process to exit is answered `ErrBusy`, which
  `errors.Is` matches, where its error had no sentinel to match.
- A `StartChild` or `StartChildFrom` held because the named child had
  exited, its `Down` not yet handled, is answered when a `StopChild` of
  that child forgets it. It waited for another child's `Down`, or until
  its caller gave up, since `StopChild` demonitors the child and its `Down`
  never came.
