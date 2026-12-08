# Changes

Each release says what broke and how to move, what was added, and what was
fixed. A change to `braid.actor.v1`, the messages supervisors are called
with, says whether nodes of the last release and the new one can call each
other's supervisors.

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
