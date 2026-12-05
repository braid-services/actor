# Plan: braid.services/actor

The `actor` package of floatdrop/grpcproc v0.17.0 (de3fcf2), moved to its
own repository onto braid.services/proc: a handler loop in the style of
`gen_server`, supervisors that start children and restart what fails, and
workers that answer calls while the actor goes on. Minimal, documented, and
checked against a written list of what it promises, as proc is. The source
is frozen: no fixes land there.

This file lives at the repository's root until v0.1.0 is tagged, then is
deleted; git keeps it.

## Status

Phases 0 to 4 are done (2026-12-05): bootstrap, import, the safety net, the
audit, and the documentation. `docs/INVARIANTS.md` maps 21 promises, each
broken on purpose with the tests that failed; both mutation passes leave no
survivor but one log record, marked equivalent; coverage is 100% and CI
fails below it; the nightly job runs the stress suite. proc closed the
window in `Node.Wait` the supervisor had polled past (its I34).
`StartChildFrom` lost its watch options (D10), and three bugs carried over
from grpcproc are fixed. The README, the godoc's examples, `docs/DESIGN.md`
and `CHANGES.md` are written. What is left is the release, after proc's
(Phase 5).

## Decisions

proc's decisions cited here (D16, D17, D19) are in its `PLAN.md`, which
its v0.1.0 deleted: read it at proc's `c0f9da2`.

| # | Decision | Consequence |
|---|---|---|
| D1 | Module `braid.services/actor`, package `actor`; the repository is github.com/braid-services/actor, and braid.services serves the import path | The site's `src/modules.ts` lists the module, as a prerelease until v0.1.0 |
| D2 | The repository holds the package, its proto and their tests, nothing else | The examples, the Inspector's view of a supervisor and the protoc plugin are not imported |
| D3 | Fresh history: one import commit naming floatdrop/grpcproc@v0.17.0 | The rationale that lived in old commit messages and the old `docs/DESIGN.md` moves into this repository's `docs/DESIGN.md` as it is needed |
| D4 | Dependencies: the standard library, braid.services/proc and protobuf | Until proc's v0.1.0, `go.mod` requires a commit of proc's `main`. What actor needs of proc is changed in proc, before its tag, not worked around here |
| D5 | Names on the wire say `braid`, names seen from Go say `actor`, as in proc | Proto package `braid.actor.v1` at `proto/braid/actor/v1/actor.proto`, Go package `braid.services/actor/proto/braid/actor/v1` (`actorv1`); the tests' messages `braid.actor.test.v1`; error prefixes `actor: ` |
| D6 | `braid/proc/v1/proc.proto`, which `actor.proto` imports for `PID`, is a copy under `third_party/` of the one in the proc that `go.mod` requires | buf's workspace holds `proto`, `internal` (the tests' messages) and `third_party`, and generates the first two. CI fails when the copy and the required proc's differ |
| D7 | A remote start and watch follows proc's D19: the caller watches the PID the supervisor answers with, once it has answered | A child that exits between its start and the watch is `Down{noproc}`, or an exit signal with `noproc`; the supervisor places no caller's watch on the child it answers with. A supervisor still watches its own children from before they run (`SpawnMonitor`), on their node |
| D10 | `StartChildFrom` places no watch: `StartOption`, `WithMonitor` and `WithLink` go, and it returns `(proc.PID, error)` | Since D7 the options did what `p.Monitor(pid)` or `p.Link(pid)` after the call does, at the same moment; they cost an option type, a check that `from` is a process, and an error for both at once. `CHANGES.md` says how to move |
| D11 | `Serve(h, call, message)` runs a contract's handler, which protoc-gen-braid writes from a protobuf service, as `Run` runs a `Handler`: calls to `call`, what is sent to `message`, the optional interfaces found on `h` | protoc-gen-braid's generated `Run<S>` and `<S>Child` run a handler through it, so a process declared in proto is an actor with no `HandleCall` or `HandleMessage` written by hand (protoc-gen-braid's Q1). `Run` and `Serve` share one loop, `loop`; the map gains I22 |
| D8 | Verification as in proc: an invariant map, mutation testing in proc's two passes, 100% coverage, the nightly stress run | No formal model unless the audit finds a protocol worth one |
| D9 | The first tag is v0.1.0, after proc's v0.1.0, and requires it | Never tag a version not meant to exist, as the proxy keeps it |

## Open questions

A question goes here with its default until decided and the phase that
settles it, and moves to the decisions once settled. None is open.

## Phase 0: bootstrap

1. `git init` here, and the public GitHub repository
   `braid-services/actor`.
2. `go.mod`: `module braid.services/actor`, `go 1.27.1`, no requirements
   until Phase 1 brings code that has them.
3. `LICENSE` (MIT), proc's `.golangci.yml`, a `doc.go` with the package
   clause, a README that points here.
4. `CLAUDE.md`: proc's working rules, and D4's: what actor needs of proc
   goes to proc.
5. CI: gofmt, vet, lint and tests.
6. braid.services serves `braid.services/actor` (D1).

Done when: CI runs on the empty package, and
`GOPROXY=direct go list -m braid.services/actor@main` resolves from a module
outside the repository.

## Phase 1: import

One commit, `Import actor from floatdrop/grpcproc v0.17.0`. Every Go file is
v0.17.0's with package clauses, import paths and qualified names renamed
(`grpcproc` to `proc`, `grpcproctest` to `proctest`, `grpcprocv1` to
`procv1`), except where proc removed what actor used, each named in the
commit message:

- `Addr.CallMonitor`, `Addr.CallLink`, `Msg.Watch` and `WatchedBy` (proc's
  D19): D7;
- `Node.Subscribe` (proc's b9d59e3): a supervisor waits for a stopped child
  with `Node.Wait`;
- `Node.Name` (proc's D16): `ID().Name`;
- in the tests, `Node.SendTo` and `Node.CallTo` (proc's D17) and
  `ReasonKilled`, which proc never produced.

What comes over:

| From floatdrop/grpcproc | To |
|---|---|
| `actor/*.go`, tests included | root, `package actor` and `package actor_test` |
| `proto/grpcproc/actor/v1/actor.proto` | `proto/braid/actor/v1/actor.proto` (D5) |
| `Ping`, `Pong` and `Reserve` of `internal/testpb`, the messages the tests use | `internal/testpb/test.proto`, `braid.actor.test.v1` |

With the code come `buf.yaml` and `buf.gen.yaml` (`protoc-gen-go` only),
`third_party/` (D6), and in CI the coverage step and the generated-code job
(`buf lint`, `buf generate`, no diff, the copy of `proc.proto` checked).
`CLAUDE.md` gains the architecture and testing strategy, from the old
`docs/DESIGN.md`'s actor sections, kept to what this repository holds.

Done when:
- the gate passes: `test -z "$(gofmt -l .)" && go vet ./... && golangci-lint run ./... && go test -race -count=1 ./...`;
- `go test -list '.*' .` lists v0.17.0's tests, but for those D7 changes,
  each named in the commit message;
- coverage of `.` is measured, and held at 100% from Phase 2.

## Phase 2: the safety net

- `docs/INVARIANTS.md`: what actor promises, a section each, with the code
  that keeps it and the tests that fail when it is broken on purpose, and
  proc's `scripts/invariants.sh` checking every section has a guard.
  Candidates: restart strategies and their order, restart intensity and
  escalation, a restart that waits for a name to be free, shutdown order
  and its bounds, significant children and auto-shutdown, held starts,
  `ErrBusy` while a stop waits, a worker's place free before its answer.
- Mutation testing, proc's two passes (gremlins v0.7.0 and
  `scripts/mutate.sh`), with `testdata/mutation/equivalent.txt`, and the
  weekly job.
- Coverage at 100%, and CI fails below it.
- The two branches the import added that no test reached on purpose go,
  not tested: `await` went on after `Node.Wait`'s noproc for a process
  that still held its name, a window inside proc's exit that no hook
  reaches. proc closed it (D4): a process found exited has left the
  registry (proc's I34, 9fcaa64), so `await` returns once `Wait` does.
  `startChild` held a start for a child proc reported `StateExiting`,
  which no caller can tell from one answered just before the child
  returned.
- The nightly stress run: `go test -race -count=25 -cpu=1,2,4,8 ./...`.

Done when: every invariant has a guard, both passes leave no unexplained
survivor, and coverage is 100%.

Done (2026-12-05). 68 breaks of the code, each run against the suite;
each that broke nothing gained a test that fails with it, but two, both
recorded in the map: a worker's place freed after its answer, which no
test can catch, and `stop` keeping its monitor, which changes nothing a
test can see. go-mutesting's 270 mutants: 21 lived at first, 20 killed by
tests written for them or by deleting the code they changed, one, a log
record, marked equivalent; gremlins' 8 survivors of 124 were killed the
same way. The blocks of no statement, `CallsOnly.callsOnly`'s body, are
not counted as unrun.

## Phase 3: audit and shrink

Each exported identifier earns its place: something an application cannot
write in a few lines over proc, or that it would get wrong. Each kept one has
its reason in `docs/DESIGN.md`, and each removed one a line in `CHANGES.md`
saying how to move. What actor needs and proc lacks is fixed in proc before
proc's v0.1.0 (D4).

1. Audit each exported identifier against that bar; record what goes in
   the decisions, and why each kept one stays in `docs/DESIGN.md`.
2. Remove what fails it: `StartOption`, `WithMonitor` and `WithLink` (D10).
3. Fix what the audit finds wrong, each with a test and a section of the
   map when it is a promise: a `ChildSpec` renamed after it is built
   registered under its old name, and a `proc.WithName` among a child's
   options replaced its name (I21); a start of a name an old process held
   past its `Shutdown` was refused as a second child of the name, and is
   answered `ErrBusy` (I08).
4. `CHANGES.md` for v0.1.0: how to move from floatdrop/grpcproc v0.17.0,
   and what was fixed.

Done when: every exported identifier is kept for a reason `docs/DESIGN.md`
gives, or gone with a line in `CHANGES.md`, and the gate, coverage, both
mutation passes and the map are as Phase 2 left them.

Done (2026-12-05). Of the exported identifiers only `StartOption`,
`WithMonitor` and `WithLink` failed the bar. The map gained I21, and I08
and I15 changed; 72 breaks were run against the final tree, with the same
two that fail nothing. go-mutesting's 257 mutants and gremlins' 117
leave no survivor but the log record.

## Phase 4: documentation

The README with an example, godoc examples that run, `docs/DESIGN.md`, and
`CHANGES.md`.

1. `example_test.go`: examples that run, on a node of their own: an actor
   (`Example`), a supervisor restarting a child (`ExampleSupervise`), a
   pool of anonymous children (`ExampleStartChild`), a factory
   (`ExampleChildFactory`), and workers (`ExampleWorkers_ReplyLater`).
2. The README: what the package is, a whole program, what is in it, and
   where the rest is documented.
3. The package doc names all three parts: the handler loop, supervisors
   and workers.
4. `docs/DESIGN.md` and `CHANGES.md`, begun in Phase 3, are complete for
   v0.1.0.

Done when: the examples pass, run after run; the README's program builds
and prints what it says; and each claim of the README, the godoc and
`docs/DESIGN.md` has been checked against the code.

Done (2026-12-05). Five examples, run 1000 times with the race detector and
1000 without, on 1 and 4 CPUs, without a failure; the README's program
prints 5; the claims were checked against the code, and reviews corrected
those it did not keep: of links and waits in `docs/DESIGN.md`, of anonymous
children and other nodes in the README, and of `Child`'s type inference,
which works.

## Phase 5: release

After proc's v0.1.0: `go.mod` requires it, the stress run passes, and
v0.1.0 is tagged when:
- no question is left open;
- every invariant has a guard and both mutation passes are clean;
- what cites this file stands without it, since it is deleted at the tag;
- the site's prerelease note for actor goes.
