# actor: design

`braid.services/actor` runs handlers as braid.services/proc processes: a
handler loop in the style of `gen_server`, supervisors that start children
and restart what fails, and workers that answer calls while the actor goes
on. It uses only proc's public API: an actor, a supervisor and a worker are
each a proc process, and an application that wants another shape writes it
over proc as this package does.

This is why each part is as it is, and what was left out.
[`INVARIANTS.md`](INVARIANTS.md) lists what the package promises, a section
each (`I01`, `I02`, ...), with where the code keeps it and the tests that
fail when it breaks; this document cites those IDs. `CLAUDE.md` has the
working detail for a change, and [`CHANGES.md`](../CHANGES.md) what changed,
release by release.

## Contents

- [Principles](#principles)
- [The handler loop](#the-handler-loop)
- [Supervisors](#supervisors): [strategies and restarts](#strategies-and-restarts),
  [stopping](#stopping), [names wait](#a-goroutine-cannot-be-killed-so-names-wait),
  [a busy supervisor](#a-supervisor-that-waits-answers-errbusy),
  [significant children](#significant-children)
- [Children from anywhere](#children-from-anywhere)
- [Workers](#workers)
- [What was left out](#what-was-left-out)

## Principles

- **Only proc's public API.** What actor needs that proc lacks is added to
  proc, as `Node.Wait`'s exactness was (proc's I34): the supervisor starts a
  child's name again once `Wait` returns, or once the `Down` of a process it
  left behind comes, with no window of its own to poll past.
- **Each exported identifier earns its place**: it does what an application
  cannot write in a few lines over proc, or would get wrong. What is a few
  lines over proc is left to the application: see [What was left
  out](#what-was-left-out).
- **OTP's shapes where they fit.** The loop is `gen_server`'s, the
  strategies, restart policies, intensity and auto-shutdown are
  `supervisor`'s, with the names OTP gives them, so what is known of OTP
  carries over. Where Go differs, the difference is named: a goroutine
  cannot be killed (I08), and a spec holds Go functions, which no message
  carries (I12).

## The handler loop

`Run(h)` turns a `Handler[M]` into a process function, for `Node.Spawn`,
`Process.Spawn` or `Process.SpawnMonitor`. A handler is a struct holding its
dependencies, built by a constructor, so it fits a DI container; the loop is
the package's, not the application's, because what it does at the edges is
easy to get wrong (I16):

- an error from `HandleMessage` ends the actor with it, while one from
  `HandleCall` is the reply and the actor goes on: a caller's bad request
  must not end the process that answers everyone;
- `ErrStop` ends it normally, and from `HandleCall` replies first, so the
  caller that asked it to stop hears back;
- `ErrNoReply` leaves the call open, for the `Pending` that `Later(ctx)`
  returns, answered from any goroutine, or for `Workers.ReplyLater`;
- `Terminate` runs however the actor ends, a panic (which then goes on, for
  proc to report) and `runtime.Goexit` included, with the exit an `Exit`
  asked for as its error when one did; but not after `Init` fails, as
  nothing was set up.

### A handler takes a context and the message

```go
func (o *Orders) HandleCall(ctx context.Context, order *orderspb.Order) (proto.Message, error)
func (c *Counter) Sum(ctx context.Context, n *counterv1.Number) (*counterv1.Total, error) // a contract's
```

A handler is handed `ctx` and the message's body, as a gRPC server's method
is handed `ctx` and the request, and a contract's call has the very
signature protoc-gen-go-grpc writes for the same rpc: a gRPC method's body
moves into a process unchanged (I23). The process and the `Msg` were
handed before, and most handlers used neither; none built the message's
context, so none saw the caller's deadline.

- **The message's context.** `ctx` is `m.Context(p.Context())`: the
  message's metadata over the actor's, and, for a call, the caller's
  deadline; it ends when the actor is told to exit. Work started with it
  stops when nobody waits for it, and carries the trace with no code to
  copy it. `Init`, `HandleDown` and `HandleExited` are handed the actor's
  `Context`; `Terminate` that context without its cancel, as it has ended
  by then whenever the actor was told to exit.
- **The process is in the context.** proc puts the process in its
  `Context`, and the sender in the message's: `proc.Self(ctx)` is the actor,
  for its `Log`, its watches, its spawns and as the `Caller` it sends as,
  and `proc.Sender(ctx)` the sender. A handler does not take the process's
  `Receive`, which is the loop's. `Log(ctx)` is the actor's logger, and the
  default one for a context of no process, so a handler called by a test
  with any context logs.
- **A call's context is the handler's own.** It ends when `HandleCall`
  returns, as an `http.Request`'s does, whether or not its caller set a
  deadline, so work that leaks past the handler fails the same way in a
  test and in production. A sent message's context ends with the actor:
  a cancel for it would lock the process's context for every message, for
  nothing a sender waits on. What outlives the handler is a `Pending`, or
  a worker's context.
- **An answer given later is a `Pending`.** `Later(ctx)` returns the call
  `ctx` is handling, which `Pending.Reply` answers once, from any
  goroutine, while `HandleCall` returns `ErrNoReply`; of a context of no
  call it answers `proc.ErrNotCall`. `Pending.Context(parent)` is the
  call's context over parent, for the work that answers it: the handler's
  own has ended by then. The call's context holds the `Msg`
  for it, in one allocation, made only for a call. If the actor exits
  first, the caller gets `proc.ErrNoProc`, as proc answers the calls a
  process leaves.
- **Downs and Exiteds are values.** `Initializer`, `Terminator`,
  `DownHandler` and `ExitedHandler` lost their type parameter, which only
  the process used, so a contract's handler embeds none of `M`.
- **A method of another signature is refused.** The loop finds the
  optional methods by type assertion. Without a check, an `Init` that kept
  v0.2's signature would compile and never run. Only if the assertion fails
  does `optional` look up the method. `Run` and `Serve` panic if it takes
  a `*proc.Process` first, v0.2's form (I24).
  Any other method of the name is the handler's own: an embedded
  `list.List` brings an `Init`, which the lifecycle has no claim to.

The optional interfaces, `CallHandler`, `DownHandler`, `ExitedHandler`,
`Initializer` and `Terminator`, are found once, by type assertion, so a
handler implements what it needs and nothing else. Without `HandleCall` a
call is answered with an error rather than left to time out; Downs and
Exiteds a handler does not take are dropped.

An `Exited` from the actor's parent ends it with the parent's reason even
when it traps exits (I17), as it ends a `gen_server`: a child spawned with
`proc.LinkParent` ends with its parent at the next message its loop takes,
whatever its handler does with exits. A goroutine cannot be killed, so one
stuck in a handler runs on until the handler returns.

`CallsOnly` is the `HandleMessage` of an actor that only answers calls: a
message sent without a call is logged at Warn and dropped, and the actor
goes on (I18), as `gen_server`'s default `handle_info` does, so a stray
sender cannot crash it. Without it, such an actor writes a `HandleMessage`
that either drops silently or ends the actor. `Run` panics for a handler
that embeds `CallsOnly` but has no `HandleCall`, which is what passing a
value whose `HandleCall` has a pointer receiver gives: the actor would
otherwise answer every call with an error.

`Serve(h, call, message)` is the loop for the handler of a contract, which
protoc-gen-braid writes from a protobuf service: an interface with a
method per rpc, and `handle<S>Call` and `handle<S>Message`, unexported,
which hand a message to the method its type is for. The generated `Run<S>` and
`<S>Child` run the handler through `Serve`, so a process declared in proto
is an actor with no wiring by hand (I22). The handler would otherwise write
a `HandleCall` and a `HandleMessage`, a line each handing to those
functions: generated code cannot add methods to the application's type,
and a generated wrapper that had them would hide the handler's own `Init`,
`Terminate`, `HandleDown` and `HandleExited` from `Run`'s type assertions.
So the loop takes the dispatch as two functions and looks for the other
interfaces on `h`; `h`'s own `HandleCall` and `HandleMessage`, if it has
them, are not called, as the contract's dispatch is the actor's. `Serve`
panics for a nil `call` or `message`, as `Run` does for a misbuilt
`CallsOnly`, rather than make an actor that panics at the first message
the nil one is for. A nil `call` is not taken for an actor without calls,
which `Run` answers with an error: the contract's dispatch always has
both.

## Supervisors

`Supervise(n, Spec)` starts a supervisor process and its children, in order,
and returns once they have all started. If a child fails to start,
`Node.Wait` on the supervisor ensures it has stopped its children and
freed its own name before the error reaches the caller.

A supervisor is the part of OTP an application gets wrong most easily
over bare processes: in what order to stop and start, how
often to give up, and when an old process is gone. A child supervisor is a
child like any other (`ChildSupervisor`), so a tree is built by nesting
`Spec`s.

`Spec` is plain data and `ChildSpec` is built by `Child`, `ChildFunc`,
`ChildInstance` or `ChildSupervisor`. A spec is checked whole before
anything starts (I14). `ChildSupervisor` copies the
children and factories so a later start uses the same tree. `Child` builds
a fresh handler for each start (I16): a restart begins from a clean
state, which is the point of restarting, and
reusing one handler across starts is the mistake it rules out. `ChildFunc`
runs a plain process function, for a child that is not a handler loop;
`Child` is `ChildFunc` over `Run`. `ChildSpec`'s fields are exported so a
spec can be read and changed, and the `With` methods return a changed copy,
so a list of children is one literal. A child is registered under the `Name`
its spec has when it starts (I21), so a copy renamed after it was built, a
factory's of a template say, registers its new name, and a `proc.WithName`
among its options does not replace it.

`ChildInstance` builds a function and its spawn options once for each child
(I26). A checkpoint the function saves and an inspect function reads then
belongs to one child across restarts, not to every use of its spec.

### Strategies and restarts

`OneForOne`, `OneForAll` and `RestForOne` say which children a child's exit
restarts (I01), and `Permanent`, `Transient` and `Temporary` whether it does
(I03), as in OTP. Children start in order and stop in reverse order, at a
restart as at the end (I02), so a child may rely on those before it: they
started first and stop last. A group restart brings back what was running
and nothing more (I05): a transient child that had ended normally stays
ended, and a temporary one is stopped for good. If a process has already left
the registry, the supervisor keeps its monitor (`awaitingDown`). The
reason in its `Down` decides whether it stays stopped or joins the restart
(`pending`), without counting another restart.

`MaxRestarts` within `Within`, 3 in 5s by default, bound how often a
supervisor restarts before it gives up and ends with `ReasonMaxRestarts`
(I04). The reason is abnormal, so the supervisor above restarts this one,
and failure escalates up the tree until a level that can recover, or the
top, which ends. A failed start counts as another restart. Slow retries
can outlast the window, so they run in a loop that checks for exit before
each start.

A child is spawned monitored and linked to its supervisor, before it runs
(I06), with `SpawnMonitor` and `proc.LinkParent`: its exit is seen with its
own reason however soon it comes, and it is told to exit when a supervisor
ends without stopping it. The link goes one way. A supervisor does not trap
exits, so linking it to its children (`proc.LinkChild`) would end it
whenever one did; it learns of a child's exit from the monitor instead. A
`Down` is a child's exit only when it is of the monitor held for the child's
current process (I20).

### Stopping

Stopping a child is `Demonitor`, `Exit` with reason `shutdown`, and a wait
for it with `Node.Wait`, up to its `Shutdown` (I07): 5s for a worker by
default, and `Infinity` for a child supervisor, which needs the time to stop
its own children in order. A supervisor that ends, for any reason, stops its
children first: its `run` defers `stopAll`. `Node.Wait` rather than the
mailbox, because the wait also runs after the supervisor itself was told to
exit, when `Receive` no longer waits.

A supervisor told to exit while it waits for one child stops the rest and
ends once that wait is over, and starts nothing that was asked of it
meanwhile. Its loop looks at its `Context` before each message (`next`):
the wait polls the mailbox, and proc reports an exit ahead of mail only
once, to that poll. It answers the calls with `ErrBusy` as it goes on to
stop its children (`await`), not once the last has stopped: `busyAfter`
counts for each child, so many quick stops would never reach it. Not with
`proc.ErrNoProc`, which says that the supervisor is gone, its children
stopped and its name free: a caller that tries again hears that once it is
so. A refusal to another node goes from a goroutine, as it may wait for a
dial.

### A goroutine cannot be killed, so names wait

proc cannot kill a goroutine: a child that ignores its `Exit` runs on past
its `Shutdown`, and holds its name until it returns. OTP's supervisor kills
such a child; here it is reported and left behind. One that holds a name,
its own or, for a supervisor, its subtree's, is kept, monitored
(`kid.left`), and nothing starts under that name (I08). A `ChildInstance`
holds its state in the same way (I26); other anonymous workers are let go.
A restart that reaches a child kept so waits for its exit before
starting it and the children after it, and the supervisor goes on with its
mailbox meanwhile; the supervisor's own end waits for it, so a supervisor
started in its place meets no old process under its names. A `StartChild` of
the name meanwhile is answered `ErrBusy`, to make again, unless the child is
a `Spec`'s that has ended for good, whose name stays taken: held until the
old process exits, the call would wait on a goroutine that may never return,
and that may be the caller. So is a `StartChild` while a restart waits, as
the child would start before those the restart owes a start.

Waiting needs proc to be exact: once `Node.Wait` returns, or a monitor's
`Down` of the process comes, the process has left the registry and its name
is free (proc's I34, which proc promises for this), so a restart spawns
under the name at once, with nothing to poll. A child's name is the one its
spec gives, whatever `proc.WithName` its options hold, which proc's
`WithName` lets the supervisor decide: the last applies, and an empty one
registers nothing.

### A supervisor that waits answers ErrBusy

While a supervisor waits for a child to exit it is not in `Receive`, and a
child told to exit may be calling it, from a `Terminate` say: the child
waits for the answer, the supervisor for the child. Every supervisor above
waits for this one in turn. So while it waits, the supervisor takes what is
queued, to handle after the wait, and once the wait has lasted `busyAfter`
(100ms), and not before, answers calls with `ErrBusy` (I09), including
calls held for a child's `Down`. It checks for exit and timeout between
messages, even when the mailbox never empties. A quick stop answers
every call; a slow one frees its callers, which may try
again. A handler that calls `StartChild`, `StopChild` or `Children` passes
its `ctx`, which ends when its process is told to exit, so a supervisor
that is stopping it does not wait on a call it cannot give up.

A supervisor restarts a child as it handles the child's `Down`, and
answers `Children` only once it has handled the exit of every running
child whose process has gone (I25), holding the call as it holds a
`StartChild` of a gone child's name (I10). A process out of the registry
has a `Down` on its way, its monitor placed before it ran (I06), so the
hold ends. A program that waits for a child to fail with proc's
`Node.Wait`, then calls `Children`, sees what replaced it, with no timer
to guess at.

### Significant children

`AutoShutdown` and `ChildSpec.Significant` are OTP's: a supervisor whose
work is done when some of its children are ends itself, with reason
`shutdown`, when any or all of its significant children end for good (I13).
A child a restart owes a start still counts, and one `StopChild` stopped
ends nothing: stopping a child by hand is not its work being done. A
permanent child cannot be significant, as it never ends for good.

## Children from anywhere

`StartChild` adds a child to a running supervisor, after its others: the
supervisor's like them, but forgotten once it ends for good (I11). Anonymous
children, with an empty name, are how a supervisor keeps a pool, each
started as it is needed. A spec holds Go functions, which no message
carries, so `StartChild` hands it over in memory, through a package-level
table by id, and the supervisor refuses a caller of another node (I12),
whose id would name another spec, or none.

A `StartChild` of a name whose child runs starts nothing and answers that
child's PID with `ErrAlreadyStarted`: "start it unless it runs" is one call,
and the race between asking and starting is decided in the supervisor's
mailbox, not the caller's. One whose child has exited, and whose exit the
supervisor has yet to handle, is held until it has (I10): answered then, the
caller would get a child known to be gone. It gets the child restarted, or a
fresh start of its spec.

`StopChild` stops a running child and makes the supervisor forget it: it is
not restarted, and a significant one ends nothing. `Children` reports, a
`ChildInfo` each, what the supervisor knows when it answers, out of date as
soon as it is taken, which is why `StartChild`, not `Children`, is how to
start a named child unless it runs. Both work across nodes: they carry a PID
and data.

`StartChildFrom` is `StartChild` for a caller that cannot hand over a spec:
it names one of the supervisor's `Spec.Factories`, and sends an argument, a
message, that the factory turns into a spec on the supervisor's node, with
that node's Go functions and dependencies. `ChildFactory` builds a factory
from a function of the argument's type, which it unpacks, so a factory is
typed and a wrong argument is refused before it runs; `ErrNoFactory` answers
a name the supervisor has no factory of. Factories are part of the `Spec`,
so what a supervisor can be asked to start is declared where what it starts
is, and a restarted supervisor has them still. A factory's refusal is the
caller's error as the factory returned it (I15): admission goes in the
factory, with an error per reason a caller tells apart, a room that is full,
say.

`StartChildFrom` returns the child's PID and places no watch: the caller
watches it, `p.Monitor(pid)` or `p.Link(pid)`, once the call has answered,
and a child that has exited by then is `Down{noproc}`, or an exit signal
with `noproc`. A watch placed with the start, with no gap, would need a
call's answer to carry a watch, which proc dropped: it cost a field each way
on the wire and a watch state on every open call. The supervisor has no such
gap: it watches the child from before it runs, and restarts it as its spec
says. An option that only moved the caller's line into the package did not
earn its place.

## Workers

`Workers.ReplyLater(ctx, fn)` answers the call `ctx` is handling from a
worker process linked to the actor, while the actor goes on with its
mailbox: a slow answer holds up
neither the actor nor the messages behind it. At most n run at once, as
`NewWorkers(n)` sets, across every `Label` of one `Workers`, and past that
the call is answered `ErrWorkersBusy` at once (I19): waiting for a place
would hold up the actor, and deadlock it when a worker calls it back. The
error says the call was never handled, so making it again cannot run it
twice.

A spawn hook may panic even though proc still starts the worker. The
worker waits for `Spawn` to return successfully before running fn. On
failure or panic, `ReplyLater` returns the place itself.

`fn`'s `ctx` is the call's context over the worker's: the call's metadata
and deadline, ended when the worker is told to exit, and `proc.Self` of it
is the worker, to send and call as.

Workers are processes, not goroutines: linked to the actor, so they are told
to exit with it, and a function that watches its context ends then; seen by
`Node.Processes`, profiles and metrics under their label; and their panics
are proc's to report, after the call is answered "panic: …". A worker's
one deferred reply frees its place before sending the answer, so a caller
that has the answer finds the place free. `Label` is for those listings:
answers of different kinds, a tool's name say, are told apart by their
label while sharing one bound.

## What was left out

- **Watch options on `StartChildFrom`**: see [Children from
  anywhere](#children-from-anywhere).
- **The rest of floatdrop/grpcproc's `actor` directory**: its examples, the
  Inspector's view of a supervisor and the protoc plugin are applications of
  the package, or tools over proc, and live with them.
- **Killing a child.** OTP's `brutal_kill` has no Go counterpart: a child
  that ignores its `Exit` is waited for, and its name with it (I08).
- **`gen_statem` and `gen_event`.** A state machine is a handler whose
  struct holds its state; an event manager is a process that sends to its
  subscribers. Both are a few lines over `Run` and proc.
