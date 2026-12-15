# CLAUDE.md

Guidance for Claude Code (claude.ai/code) working in this repository.

`braid.services/actor` runs handlers as braid.services/proc processes: a
handler loop in the style of `gen_server`, supervisors that start children
and restart what fails, and workers that answer calls while the actor goes
on. It uses only proc's public API.

The code came from floatdrop/grpcproc v0.17.0's `actor` package, which is
frozen: nothing is fixed there.

The package: `actor.go` (`Handler` and the optional interfaces, `CallsOnly`,
`Log`, `Run`, `Serve`, `ErrStop`, `ErrNoReply`, `Later`, `Pending`),
`supervisor.go` (`Spec`, `ChildSpec` and its constructors, `Factory`, `Supervise`, `StartChild`, `StartChildFrom`,
`StopChild`, `Children`, and the supervisor's loop: restarts, stops, waits),
`workers.go` (`Workers`, `ReplyLater`). `proto/braid/actor/v1` is what
supervisors are called with; `internal/testpb` holds the tests' messages;
`third_party/braid/proc/v1/pid.proto` is proc's, for buf to resolve
`actor.proto`'s import. Tests are grouped by behaviour, in files named
for it, with shared helpers in `helpers_test.go`; `example_test.go` holds
the godoc examples. `docs/DESIGN.md` is why each part is as it is,
`CHANGES.md` what changed, release by release, and `docs/INVARIANTS.md` is
what the package promises and the tests that guard each promise; `scripts/`
checks that map and runs mutation testing, whose equivalent mutants are
listed in `testdata/mutation/equivalent.txt`.

## Working rules

- **Target modern Go.** Invoke the `modern-go-guidelines:use-modern-go` skill
  before writing Go here, and follow it: prefer `slices`, `maps`, `cmp`,
  range-over-func, and the rest of what Go 1.27 offers over legacy patterns.
  (If the skill is not listed, install it:
  `/plugin install modern-go-guidelines@goland-claude-marketplace`.)
- **Never reimplement the standard library.** No hand-rolled `max`/`min`,
  `slices.Contains`, `slices.SortFunc`, `maps.Keys`, `cmp.Or`, `errors.Join`,
  `sync.OnceValue`. If a builtin or stdlib function does it, call it.
- **Dependencies are the standard library, braid.services/proc and
  protobuf**. What actor needs of proc is changed in proc, in
  github.com/braid-services/proc, not worked around here.
- **Names on the wire say `braid`, names seen from Go say `actor`**:
  the proto package `braid.actor.v1`; error prefixes `actor: `.
- **Comments are short.** State what the code does or which invariant it
  carries, in one line where possible. Do not narrate the change, justify the
  edit, compare with the previous version, or record history: the deep
  rationale belongs in `docs/DESIGN.md` and in commit messages.
- **Review every change before committing it.** Run the gate below, then run
  the `code-review` skill over the diff, uncommitted changes included, and act
  on its findings; re-run it after a large follow-up change. A change is not
  finished, and not committed, until both pass. Only a trivial edit to prose
  or a test may skip the review.
- **Check behaviour claims against the code.** A README, godoc or DESIGN
  sentence about what the package does is a claim a reviewer verifies line by
  line; write it as one.
- **Before 1.0, prefer the cleaner API and the cleaner wire.** A minor
  release may break either. The release notes say how to move.
- **Before pushing:** fetch `origin/main` and rebase on it, then run the
  gate.

## Commands

```sh
go test -race -count=1 ./...                         # the suite; always with -race
go test -race -count=1 -run '^TestStartChildFrom$' .  # one test
go vet ./... && golangci-lint run ./...              # lint (config in .golangci.yml)
test -z "$(gofmt -l .)"                              # formatting gate
buf lint && buf generate                             # after editing a .proto
go test -race -count=25 -cpu=1,2,4,8 ./...           # the nightly stress, for a change to how the supervisor waits
(c=$(mktemp -d) && trap 'rm -rf "$c"' EXIT && GOCACHE=$c go run github.com/go-gremlins/gremlins/cmd/gremlins@v0.7.0 unleash --exclude-files '/' --timeout-min 60s --threshold-efficacy 100 .)  # mutation: operators flipped, in a throwaway GOCACHE
ALLOW=testdata/mutation/equivalent.txt scripts/mutate.sh . /tmp/mutation  # mutation: statements and branches removed (go-mutesting, see the script)
scripts/invariants.sh                                # every invariant of docs/INVARIANTS.md has a guard
```

`buf generate` needs `protoc-gen-go` v1.36.12, the version CI regenerates
with. After changing the proc that `go.mod` requires, copy its
`proto/braid/proc/v1/pid.proto` over `third_party/braid/proc/v1/pid.proto`
(`go list -m -f '{{.Dir}}' braid.services/proc` is where it is): CI fails
while the two differ.

The gate, as CI runs it. Run it before committing:

```sh
test -z "$(gofmt -l .)" && go vet ./... && golangci-lint run ./... \
  && scripts/invariants.sh && go test -race -count=1 ./...
```

Then coverage, which must stay at 100%: the check lists the statements no
test runs, and prints nothing when there are none (`go tool cover`'s total
is rounded, and prints 100.0% with one statement in two thousand missed). A
block of no statement, such as `CallsOnly.callsOnly`'s empty body, is none.

```sh
go test -count=1 -coverprofile=coverage.out -coverpkg=. . >/dev/null \
  && awk 'NR > 1 && $2 > 0 { runs[$1] += $NF } END { for (b in runs) if (runs[b] == 0) print b }' coverage.out
```

To work on actor and proc together, a `go.work` (ignored by git) in this
directory with `use . ../proc` builds against the proc checkout beside it.

## Architecture

**Only proc's public API.** An actor, a supervisor and a worker are each a
proc process; nothing here reaches inside proc, and what actor needs that
proc lacks is added to proc.

**The handler loop.** `Run(h)` turns a `Handler[M]` into a process function.
Handlers take a context and the message: `HandleMessage` and `HandleCall`
the message's context over the actor's (`m.Context(p.Context())`, I23),
whose `proc.Self` is the actor and `proc.Sender` the sender; the rest the
actor's `Context`. A call's context also holds its `Msg` (`callContext`),
which `Later` and `Workers.ReplyLater` find there. `CallHandler`,
`DownHandler`, `ExitedHandler`, `Initializer` and `Terminator` are
optional, found by type assertion once. An error from `HandleMessage` ends
the actor with it; one from `HandleCall` is the reply, and the actor goes
on. `ErrStop` ends it normally, replying first from a call; `ErrNoReply`
leaves the call to be answered later, through `Later(ctx)`. `CallsOnly`
drops, with a warning, what is sent without a call. `Terminate` runs however the actor
ends, a panic (which then goes on) and `runtime.Goexit` included. An
`Exited` from its parent, when it traps exits, ends it with the parent's
reason. `Serve(h, call, message)` is the same loop, `loop`, for a
contract's handler from protoc-gen-braid: calls go to `call`, what is sent
to `message`, and the optional interfaces are found on `h`.

**Workers.** `Workers.ReplyLater`, from `HandleCall`, answers the call from a
worker process linked to the actor (`LinkParent`), at most n at once, while
the actor goes on with its mailbox. With n busy the call is answered
`ErrWorkersBusy` at once: waiting would hold up the actor, and deadlock it
when a worker calls it back. A worker's place is free before its answer
goes.

**Supervisors.** `Supervise(n, Spec)`: one-for-one, one-for-all and
rest-for-one; permanent, transient and temporary children; restart
intensity, `MaxRestarts` within `Within` (3 in 5s by default), past which
the supervisor ends with `ReasonMaxRestarts`, abnormal, so its own
supervisor restarts it. Children are spawned with `SpawnMonitor`, monitored
from before they run, and linked to their supervisor (`LinkParent`), never
the other way, since a supervisor does not trap exits. Stopping a child is
`Demonitor`, `Exit` with `shutdown`, then waiting for it with `Node.Wait`, up
to its `Shutdown` (`Infinity` for a child supervisor, whose subtree stops in
order).

**A goroutine cannot be killed, so names wait.** A restart that reaches a
named child still running past its shutdown waits for its exit before
starting it and the children after it, while the supervisor goes on with
its mailbox; nothing starts under a name an old process holds. While it
waits, the supervisor takes what is queued to handle after, and past
`busyAfter` (100ms) answers the calls among it with `ErrBusy`, so a child
that calls its supervisor while it exits holds up no chain of supervisors.

**Starting children from anywhere.** `StartChild` hands a spec, Go
functions, to a supervisor on the caller's node through a package-level
table (`requests`), by id; `StopChild` and `Children` work across nodes.
`StartChildFrom` asks a supervisor on any node for a child one of its
`Spec.Factories` builds from a message. A named child that runs is the
answer, with `ErrAlreadyStarted`. Neither places a watch: a caller
monitors or links to the PID it is answered with, and a child that has
exited by the time the watch reaches it is `noproc` (`docs/DESIGN.md`,
Children from anywhere). A spec's `start`
is given the `Name` the spec has when it starts (I21), so a renamed copy
registers its new name.

## Invariants that are easy to break

[`docs/INVARIANTS.md`](docs/INVARIANTS.md) lists what the package promises,
a section each (`I01`, `I02`, ...): the code that keeps it, and the tests
that failed when it was broken on purpose. Each such test says so above its
func, `// Guards I07.`, and `scripts/invariants.sh` fails CI when an
invariant has none, or its section's **Guards** item and the marked tests
differ: a new promise comes with its section and a test that fails without
it. The rules most easily broken:

- Nothing starts under a name an old process holds (I08): a child that
  outlives its `Shutdown` is kept in `kid.left` until its `Down`, and both
  a restart and the supervisor's end wait for it.
- Children start in order and stop in reverse order (I02), and a group
  restart brings back only what was running (I05): `pending` is what a
  restart owes, and stays set until the start succeeds.
- A held start is answered after every `Down` and every `StopChild` that
  forgets a child (I10): `answerHeld` runs in both places. A start of the
  name of a child `StartChild` added whose old process holds it
  (`kid.left`) is answered `ErrBusy`, never held: that process may never
  exit, and may be the caller (I08).
- A worker frees its place before its only reply (I19), as
  `TestWorkerReleasesBeforeItsOnlyReply` checks before proc drops duplicates.

## Testing strategy

- **Deterministic time is `testing/synctest`.** Nodes and `proctest`
  clusters run inside a bubble; a test that waits for quiet calls
  `synctest.Wait`, as one must before it ends a child whose remote watch
  it expects to see the real reason.
- **`proctest` is the cluster.** `proctest.New(t, "a", "b")` gives nodes
  linked over bufconn; supervisors and their callers on different nodes
  are a plain `go test`.
- **Examples run outside a bubble.** An example has no `testing.T`, which
  `synctest.Test` and `proctest.New` take, so `example_test.go` runs a real
  node of its own (`newNode`), and each step waits on a call's answer or
  `Node.Wait`, never on time; `Wait` answers `ErrNoProc` for a process that
  has exited already, which an example takes as its exit. `go test -count`
  runs an example once: to repeat them, run the test binary in a loop (`go
  test -c`, then `-test.run '^Example'`).
- **Black-box first.** Most tests are `package actor_test` against the
  public API; `internal_test.go` reaches the supervisor's internals.
- **Flakes are measured, not guessed.** The nightly job runs the suite 25
  times on 1, 2, 4 and 8 CPUs under `-race`. Run that locally for a change
  to how the supervisor waits, stops or drains.
- **Coverage is at 100% and CI fails below it.** A new branch with no test
  is a branch nobody has read.
- **Mutation testing checks that a test fails when the code changes**, which
  coverage cannot. Weekly (`mutation.yml`), over the package, in proc's two
  passes: gremlins flips arithmetic, comparisons and `++`/`--`;
  `scripts/mutate.sh` runs go-mutesting's mutants that turn a statement into
  a no-op, empty a branch, or weaken a condition (the script's header lists
  them). Neither removes a `defer` or `go` statement, a `:=`, a send or a
  `return`: what those do needs a test written on purpose. Each job fails on
  a mutant that lives unmarked. A survivor gets a test that kills it, or its
  code is deleted, or, when nothing observable changes, it is marked
  equivalent: for gremlins `//nomutant:<type> <reason>` on its line, for the
  script its key and why in `testdata/mutation/equivalent.txt`. The tests
  run without `-race`, so a mutant whose only effect is a data race lives
  and is judged by hand.

## Conventions

- **Generated code is generated.** `.pb.go` files come from `buf generate`
  (`buf.yaml`, `buf.gen.yaml`); CI regenerates them and fails on a diff.
- **Errors are values:** sentinels (`ErrStop`, `ErrNoReply`,
  `ErrWorkersBusy`, `ErrAlreadyStarted`, `ErrNoFactory`, `ErrBusy`) are
  matched with `errors.Is`; a factory's own refusal reaches
  `StartChildFrom`'s caller as the factory returned it.

## Tooling caveats

- **Generic methods need Go 1.27** (`go.mod` says 1.27.1).
- **golangci-lint v2** (CI pins v2.15.0) with `revive`'s `unused-receiver`
  and `unused-parameter` only, and `revive` excluded for `_test.go`, where
  handlers and process functions have fixed signatures.
