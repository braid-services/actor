# Invariants

What `actor` promises, a section each, as the code keeps it now. Each says
where the code keeps the promise and which tests fail when it does not:
every test named under **Guards** failed when the invariant was broken on
purpose (the edit is under **Broken on purpose**), and says so in the line
above its func (`// Guards I07.`). `scripts/invariants.sh` fails CI when an
invariant has no guard, or a guard names none.

IDs are stable: an invariant that goes keeps its number retired, and a new
one takes the next.

The breaks were made on 2026-12-05 (I23's and I24's on 2026-12-08), each edit run with `go test -race` and
undone. "Hung" is a test that ran out `-timeout`, or ended in synctest's
deadlock panic, which stops the package there. Where nothing failed, the
test named was written or extended then, and fails with the edit.

- [I01](#i01-the-strategy-says-which-children-restart): The strategy says which children restart
- [I02](#i02-children-start-in-order-and-stop-in-reverse-order): Children start in order and stop in reverse order
- [I03](#i03-the-restart-policy-says-when-a-child-restarts): The restart policy says when a child restarts
- [I04](#i04-too-many-restarts-end-the-supervisor-abnormally): Too many restarts end the supervisor, abnormally
- [I05](#i05-a-group-restart-brings-back-what-was-running): A group restart brings back what was running
- [I06](#i06-a-child-is-watched-from-before-it-runs): A child is watched from before it runs
- [I07](#i07-a-stop-is-bounded-and-an-end-stops-every-child): A stop is bounded, and an end stops every child
- [I08](#i08-nothing-starts-under-a-name-an-old-process-holds): Nothing starts under a name an old process holds
- [I09](#i09-a-supervisor-waiting-for-a-child-holds-no-caller-for-long): A supervisor waiting for a child holds no caller for long
- [I10](#i10-a-start-of-a-name-whose-child-has-gone-waits-for-its-down): A start of a name whose child has gone waits for its Down
- [I11](#i11-an-added-child-is-forgotten-once-it-ends-for-good): An added child is forgotten once it ends for good
- [I12](#i12-startchild-only-from-the-supervisors-node): StartChild only from the supervisor's node
- [I13](#i13-significant-children-end-their-supervisor-as-autoshutdown-says): Significant children end their supervisor as AutoShutdown says
- [I14](#i14-a-spec-is-checked-whole-before-anything-starts): A spec is checked whole before anything starts
- [I15](#i15-startchildfrom-answers-what-the-supervisor-decided): StartChildFrom answers what the supervisor decided
- [I16](#i16-the-handler-loop-ends-only-as-its-handler-says): The handler loop ends only as its handler says
- [I17](#i17-a-trapping-actor-ends-with-its-parent): A trapping actor ends with its parent
- [I18](#i18-callsonly-drops-what-is-sent): CallsOnly drops what is sent
- [I19](#i19-workers-bound-what-runs-beside-the-actor): Workers bound what runs beside the actor
- [I20](#i20-only-a-childs-current-monitor-reports-its-exit): Only a child's current monitor reports its exit
- [I21](#i21-a-child-is-registered-under-the-name-its-spec-has-when-it-starts): A child is registered under the name its spec has when it starts
- [I22](#i22-serve-runs-a-contracts-handler-as-run-runs-a-handler): Serve runs a contract's handler as Run runs a Handler
- [I23](#i23-a-handlers-context-is-its-messages): A handler's context is its message's
- [I24](#i24-a-handler-method-of-another-signature-is-refused): A handler method of another signature is refused
- [I25](#i25-children-waits-for-the-exit-of-a-gone-child): Children waits for the exit of a gone child

## I01 The strategy says which children restart

A child's exit restarts what the supervisor's strategy says: `OneForOne`
the child alone, `OneForAll` every child, `RestForOne` the child and every
child after it, those `StartChild` added included.

- **Enforced by:** `restart` (`lo`, `hi`)
- **Guards:** TestStrategies, TestRestForOneWithAddedChildren
- **Broken on purpose:** `OneForAll` restarted only the child:
  TestStrategies and 13 others. `RestForOne` restarted only the child:
  TestStrategies, TestRestForOneWithAddedChildren and 2 others.

## I02 Children start in order and stop in reverse order

A supervisor starts its children in order, its `Spec`'s and then those
`StartChild` added, and a restart starts what it owes in that order. It
stops them in reverse order, when it ends and when a group restart stops
them. `StartChild` adds no child while a restart owes a start, since the
child would start before those it owes.

- **Enforced by:** `run`, `resume`, `stopAll`, `restart` (its stop loop),
  `add`
- **Guards:** TestChildrenStartInOrderAndStopInReverse,
  TestRestartWaitsForAStuckChild
- **Broken on purpose:** `run` started the children from the last, and
  `restart` and `stopAll` stopped them from the first: nothing failed;
  TestChildrenStartInOrderAndStopInReverse was written, which fails with
  each. `resume` started them from the last: TestRestartWaitsForAStuckChild,
  TestChildrenStartInOrderAndStopInReverse. `add` started a child
  while a restart waited: TestRestartWaitsForAStuckChild,
  TestStartChildOfANameAnOldProcessHolds.

## I03 The restart policy says when a child restarts

A permanent child is always restarted, a transient one only after an exit
with a reason other than `normal` and `shutdown`, a temporary one never.

- **Enforced by:** `restartable`
- **Guards:** TestRestartPolicies
- **Broken on purpose:** a transient child was restarted after
  `shutdown`: nothing failed; TestRestartPolicies gained the case. After
  `normal`: TestRestartPolicies and 10 others. A temporary child was
  restarted: TestRestartPolicies and 2 others.

## I04 Too many restarts end the supervisor, abnormally

A supervisor that would restart more than `MaxRestarts` times within
`Within` ends instead, with `ReasonMaxRestarts`, which is abnormal, so its
own supervisor restarts it. Each failed start counts as another restart.
Retries can outlast the window; they stop when the supervisor is told to exit.

- **Enforced by:** `restart` (`history`), `resume`
- **Guards:** TestIntensityAndEscalation, TestIntensityWindow,
  TestNoRestartsAllowed, TestFailedRestartEndsSupervisor, TestExitDuringSlowRestart
- **Broken on purpose:** one restart more was allowed:
  TestIntensityAndEscalation, TestFailedRestartEndsSupervisor. No restart
  left the window: TestIntensityWindow hung. A failed start ended the
  restart without retrying: TestFailedRestartEndsSupervisor and 1 other.
  The supervisor gave up with reason `normal`: TestIntensityAndEscalation,
  TestIntensityWindow, TestNoRestartsAllowed,
  TestFailedRestartEndsSupervisor.

## I05 A group restart brings back what was running

A group restart starts again only the child that exited and the children
that were running when it stopped them: a transient child that had ended
normally stays ended, and a temporary one is stopped for good. What it owes
stays owed when a start fails, so the retry brings back the whole group.

- **Enforced by:** `restart`, `exited`, `resume` (`awaitingDown`, `pending`)
- **Guards:** TestOneForAllKeepsFinishedChildrenFinished,
  TestGroupRestartForgetsTemporaryChildren,
  TestFailedRestartBringsBackTheWholeGroup, TestGroupRestartWaitsForExitReason
- **Broken on purpose:** every child but the temporary ones was owed a
  start, running or not: TestOneForAllKeepsFinishedChildrenFinished. Every
  running child was, temporary ones too:
  TestGroupRestartForgetsTemporaryChildren,
  TestOneForAllKeepsFinishedChildrenFinished,
  TestFailedRestartBringsBackTheWholeGroup and 3 others. Each restart
  forgot what an earlier one owed: TestFailedRestartBringsBackTheWholeGroup.

## I06 A child is watched from before it runs

A child is spawned monitored by its supervisor and linked to it, before it
runs: its exit is seen with its own reason however soon it comes, never
`noproc`, and the link ends it if the supervisor ends without stopping it.
The link goes one way: the supervisor does not trap exits, and a child's
exit is its monitor's `Down`.

- **Enforced by:** `ChildFunc` and `ChildSupervisor` (`SpawnMonitor`),
  `childOpts` (`LinkParent`)
- **Guards:** TestAChildIsWatchedFromBeforeItRuns,
  TestChildrenAreLinkedToTheirSupervisor, TestRestartsLeaveOneLinkPerChild
- **Broken on purpose:** a child was spawned, then monitored a moment
  later: only TestFailedRestartBringsBackTheWholeGroup failed;
  TestAChildIsWatchedFromBeforeItRuns was written. No `LinkParent`:
  TestChildrenAreLinkedToTheirSupervisor, TestRestartsLeaveOneLinkPerChild
  and 1 other.

## I07 A stop is bounded, and an end stops every child

Stopping a child tells it to exit with `shutdown` and waits until it is
gone, up to its `Shutdown`: the `Spec`'s for a worker, 5s unless set, and
`Infinity` for a child supervisor, whose subtree stops in order. A
supervisor that ends, for any reason, stops all its children first. Told to
exit while it waits for a child, it handles nothing more, what it took from
its mailbox meanwhile included. No caller holds a stop up: a call it refuses
while it waits is answered from a goroutine if from another node, which may
take a dial.
A failed start returns only after the supervisor has exited.

- **Enforced by:** `stop`, `shutdownOf`, `await`, `run` (its deferred
  `stopAll`), `next`, `refuse`, `startSupervisor` (`Node.Wait`)
- **Guards:** TestChildShutdown, TestDefaultShutdown,
  TestSupervisorExitStopsChildren, TestSubtreeStopsBeforeItRestarts,
  TestStartAndStopAChildSupervisor, TestStartFailures,
  TestBusyMailboxDoesNotExtendShutdown,
  TestAnExitDuringAStopComesBeforeWhatIsQueued,
  TestARefusalToAnUnreachableNodeHoldsUpNoStop
- **Broken on purpose:** `stop` did not wait: TestChildShutdown,
  TestDefaultShutdown, TestSubtreeStopsBeforeItRestarts and 5 others, then
  the package hung. `await` did not return once the child was gone, only at
  its `Shutdown`: those five and 36 others, each run alone. A worker's
  default `Shutdown` was 1s: TestDefaultShutdown, then the package hung. It
  was `Infinity`: TestDefaultShutdown. A
  child supervisor had a worker's `Shutdown`:
  TestSubtreeStopsBeforeItRestarts, TestStartAndStopAChildSupervisor.
  `stop` did not tell the child to exit: TestChildShutdown,
  TestDefaultShutdown, TestSupervisorExitStopsChildren,
  TestSubtreeStopsBeforeItRestarts and 12 others, then the package hung. No
  `stopAll`: TestSupervisorExitStopsChildren,
  TestSubtreeStopsBeforeItRestarts, TestStartAndStopAChildSupervisor and 4
  others. `next` did not look at the supervisor's `Context`, or `await` kept
  only an exit it polled: TestAnExitDuringAStopComesBeforeWhatIsQueued.
  `refuse` waited for the dial: TestARefusalToAnUnreachableNodeHoldsUpNoStop.

## I08 Nothing starts under a name an old process holds

A goroutine cannot be killed: a child that outlives its `Shutdown`, a
restart's stop or `StopChild`'s, is left behind, monitored, when it holds a
name, its own or, for a supervisor, its subtree's. A restart that reaches it
waits for its exit before starting it and the children after it, while the
supervisor goes on with its mailbox, and the supervisor's own end waits for
it, so a supervisor started in its place meets no old process under its
names. A `StartChild` of the name meanwhile is answered `ErrBusy`, at once,
unless the child is a `Spec`'s that has ended for good, whose name stays
taken: the old process may never exit, and may be the caller. `Node.Wait`
returns, and a monitor's `Down` comes, only once the process has left the
registry, its name free (proc's I34).

- **Enforced by:** `stop` (`kid.left`), `resume`, `exited` (`leftRef`),
  `stopAll`, `startChild`
- **Guards:** TestRestartWaitsForAStuckChild, TestStopAStuckChild,
  TestStuckChildInASubtree, TestAnonymousChildSupervisorOutlivesItsShutdown,
  TestAStoppedChildStillExitingIsWaitedFor,
  TestStartChildOfANameAnOldProcessHolds
- **Broken on purpose:** `resume` did not wait:
  TestRestartWaitsForAStuckChild,
  TestAnonymousChildSupervisorOutlivesItsShutdown and 2 others. `stopAll`
  did not wait: TestStuckChildInASubtree,
  TestAnonymousChildSupervisorOutlivesItsShutdown,
  TestAStoppedChildStillExitingIsWaitedFor. `stop` kept no child behind:
  TestRestartWaitsForAStuckChild, TestStopAStuckChild,
  TestStuckChildInASubtree, TestAnonymousChildSupervisorOutlivesItsShutdown,
  TestAStoppedChildStillExitingIsWaitedFor and 2 others. Nor an anonymous
  supervisor: TestAnonymousChildSupervisorOutlivesItsShutdown. `forget`
  dropped a child `StopChild` had left behind before it exited, so the
  supervisor's end did not wait for it: nothing failed;
  TestAStoppedChildStillExitingIsWaitedFor was written. A `StartChild` of
  the name went to `add`, which refused it as a second child of the name, or
  with its own "try again" while a restart waited: nothing failed, and
  TestStartChildOfANameAnOldProcessHolds was written. `ErrBusy` answered the
  name of a `Spec`'s child that had ended for good too:
  TestStartChildOfANameAnOldProcessHolds.

## I09 A supervisor waiting for a child holds no caller for long

While it waits for a child to exit, a supervisor takes what is queued, to
handle after the wait. Once the wait has lasted `busyAfter` (100ms), and
not before, it answers calls, including any held for a `Down`, with
`ErrBusy` and keeps the rest. A child calling its supervisor as it exits
holds up no chain of supervisors, a quick stop answers every call, and
a child's exit during a long wait is handled after it. A supervisor told to
exit answers calls so within 100ms, two polls, as it stops its children,
however quick each stop: none waits for the last. A caller on its node is
answered before the supervisor goes on, so it hears `ErrBusy` even if the
supervisor then ends at once.

- **Enforced by:** `await`, `refuseCalls`, `refuse`
- **Guards:** TestChildCallingItsSupervisorWhileItExits,
  TestCallsDuringAQuickStop, TestADownDuringALongWaitIsHandledAfter,
  TestHeldCallDuringStop, TestAnExitDuringAStopComesBeforeWhatIsQueued,
  TestALocalRefusalComesBeforeTheSupervisorsEnd,
  TestWhatIsSavedIsHandledOnce
- **Broken on purpose:** `drain` never answered `ErrBusy`:
  TestChildCallingItsSupervisorWhileItExits. It did at once:
  TestCallsDuringAQuickStop, TestChildCallingItsSupervisorWhileItExits.
  `await` did not drain:
  TestChildCallingItsSupervisorWhileItExits. `drain` dropped what was not
  a call once busy: nothing failed, and
  TestADownDuringALongWaitIsHandledAfter, written for it, fails. `await`
  kept the calls of a supervisor told to exit, or refused only those that
  came later: TestAnExitDuringAStopComesBeforeWhatIsQueued. `refuse`
  answered every caller from a goroutine: nothing failed;
  TestALocalRefusalComesBeforeTheSupervisorsEnd was written. `next` kept in
  `saved` what it returned: nothing failed; TestWhatIsSavedIsHandledOnce,
  written for it, hangs.

## I10 A start of a name whose child has gone waits for its Down

`StartChild` or `StartChildFrom` of a name whose child runs answers that
child's PID with `ErrAlreadyStarted`. One whose child has exited, and whose
exit the supervisor has yet to handle, is held, and answered once it has:
with the child restarted, or with a fresh start of the spec if the child is
forgotten, by its `Down` or by `StopChild`.

- **Enforced by:** `startChild`, `answerHeld` (after each `Down` in `run`,
  and in `stopChild`)
- **Guards:** TestStartChildWaitsForTheDownOfItsName,
  TestStartChildHeldThenStopChild, TestStartChildOfARunningName,
  TestStartChildFromOfARunningName, TestAHeldStartIsAnsweredOnce
- **Broken on purpose:** a start of a gone child was answered at once:
  TestStartChildWaitsForTheDownOfItsName, TestStartChildHeldThenStopChild.
  Held starts were not answered after a `Down`:
  TestStartChildWaitsForTheDownOfItsName hung. Nor after `StopChild`:
  TestStartChildHeldThenStopChild. A running child's PID came back without
  `ErrAlreadyStarted`: TestStartChildOfARunningName,
  TestStartChildFromOfARunningName and 2 others. `answerHeld` kept what it
  answered: nothing failed; TestAHeldStartIsAnsweredOnce was written.

## I11 An added child is forgotten once it ends for good

A child `StartChild` or `StartChildFrom` added is forgotten once it will not
run again: a temporary one that exits, a transient one that ends normally,
one a group restart stops for good, and one `StopChild` stops, whatever its
`Restart`; one left behind past its `Shutdown` once it exits. One that fails
to start is never added.

- **Enforced by:** `forget`, `stopChild`, `add`
- **Guards:** TestStartAndStopChild,
  TestGroupRestartForgetsTemporaryChildren, TestStopAStuckChild,
  TestStartChildRefusals, TestStartChildThatFailsStartsNothing
- **Broken on purpose:** nothing was forgotten: TestStartAndStopChild,
  TestGroupRestartForgetsTemporaryChildren, TestStopAStuckChild and 3
  others. `StopChild` kept the child: TestStartAndStopChild,
  TestStartChildThatFailsStartsNothing and 1 other. A child that failed to
  start was kept: TestStartChildRefusals.

## I12 StartChild only from the supervisor's node

A supervisor refuses `StartChild` from a caller of another node: the spec,
Go functions, is handed over in this binary's memory, by an id another
binary would give to another spec.

- **Enforced by:** `control`
- **Guards:** TestStartChildRefusals
- **Broken on purpose:** a `StartChild` from another node was taken:
  TestStartChildRefusals.

## I13 Significant children end their supervisor as AutoShutdown says

A significant child that ends for good ends its supervisor, with reason
`shutdown`, once its other children are stopped: the first to end under
`AnySignificant`, the last under `AllSignificant`, which counts one a
restart owes a start. One that `StopChild` stops ends nothing, nor one that
is restarted.

- **Enforced by:** `exited`, `significantLeft`
- **Guards:** TestSignificantChildren,
  TestSignificantChildrenAddedOrStopped,
  TestAllSignificantCountsAChildDueToRestart, TestGroupRestartWaitsForExitReason
- **Broken on purpose:** `AnySignificant` waited for every significant
  child: nothing failed; TestSignificantChildren's case gained a second
  one. A significant child a restart owed a start was not counted: nothing
  failed; TestAllSignificantCountsAChildDueToRestart was written.
  Significant children ended nothing: TestSignificantChildren,
  TestSignificantChildrenAddedOrStopped.

## I14 A spec is checked whole before anything starts

`Supervise`, `StartChild` and `StartChildFrom` check a spec, its subtrees
included, before they start anything. They refuse a negative `Within`, an
enum value out of range, a negative `Shutdown` other than `Infinity`, two
children of one name (a finished child of the `Spec` included), a
significant child that is permanent or under a supervisor with no
`AutoShutdown`, a child spec or a factory not built by this package.

- **Enforced by:** `Spec.validate`, `validateChild`, `startChild`, `add`
- **Guards:** TestSpecValidation, TestFactoryValidation,
  TestAFinishedChildKeepsItsName, TestChildSupervisorKeepsTheValidatedSpec
- **Broken on purpose:** `Supervise` checked nothing: TestSpecValidation,
  TestFactoryValidation. A permanent child could be significant:
  TestSpecValidation. Two children could share a name: nothing failed, as
  a `Spec`'s second child of a name failed to spawn instead, after the
  first had started; TestSpecValidation now checks that no child starts,
  and TestAFinishedChildKeepsItsName was written, where nothing else
  refuses the name.

## I15 StartChildFrom answers what the supervisor decided

`StartChildFrom` answers the PID of the child the supervisor started, or
of the one of that name that runs, with `ErrAlreadyStarted`; or the
factory's refusal as the factory returned it, which `errors.Is` matches
across nodes, or `ErrNoFactory`, and no child starts. It places no watch:
the caller watches the PID it is answered with, if it means to.

- **Enforced by:** `StartChildFrom`, `startCall`, `control`
- **Guards:** TestStartChildFrom, TestStartChildFromRefusals,
  TestStartChildFromOfAChildThatExitsAtOnce, TestStartChildFromOfASupervisor
- **Broken on purpose:** a factory's refusal was replaced by another error:
  TestStartChildFromRefusals. `startCall` answered the zero PID:
  TestStartChildFrom, TestStartChildFromOfAChildThatExitsAtOnce,
  TestStartChildFromOfASupervisor and 10 others, each run alone; the package
  hung. `StartChildFrom` monitored the child from a process:
  TestStartChildFrom, TestStartChildFromOfAChildThatExitsAtOnce,
  TestStartChildFromOfASupervisor.

## I16 The handler loop ends only as its handler says

`HandleMessage`'s error ends the actor with it; `HandleCall`'s is the
reply, and the actor goes on. `ErrStop` ends it normally, replying first
from a call. `Terminate` runs however the actor ends, a panic included, but
not after `Init` fails. `Child` builds a fresh handler for each start.

- **Enforced by:** `loop`, under `Run` and `Serve`; `Child`
- **Guards:** TestRunLifecycle, TestRunExits, TestInitFailureSkipsTerminate,
  TestChildHandlerIsFreshOnRestart
- **Broken on purpose:** `HandleCall`'s error ended the actor:
  TestRunLifecycle and 2 others. `ErrStop` from a call ended it without a
  reply: TestRunLifecycle. `Terminate` was skipped on a panic:
  TestRunExits. `HandleMessage`'s error was ignored: TestRunExits,
  TestChildHandlerIsFreshOnRestart and 1 other. `Child` built one handler
  for every start: TestChildHandlerIsFreshOnRestart. `Terminate` ran after
  `Init` failed: TestInitFailureSkipsTerminate.

## I17 A trapping actor ends with its parent

An actor that traps exits and gets an `Exited` from its parent ends with
the parent's reason, as a process that does not trap exits would.

- **Enforced by:** `loop`
- **Guards:** TestExitFromParentEndsTheActor
- **Broken on purpose:** the parent's `Exited` went to `HandleExited` as
  any other: TestExitFromParentEndsTheActor.

## I18 CallsOnly drops what is sent

A `CallsOnly` handler drops, with a warning, a message sent without a call,
and goes on. `Run` panics for a `CallsOnly` handler without `HandleCall`.

- **Enforced by:** `CallsOnly.HandleMessage`, `Run`
- **Guards:** TestCallsOnly, TestCallsOnlyWithoutHandleCallPanics
- **Broken on purpose:** a message sent ended the actor: TestCallsOnly.
  `Run` took a `CallsOnly` handler without `HandleCall`:
  TestCallsOnlyWithoutHandleCallPanics.

## I19 Workers bound what runs beside the actor

`ReplyLater` runs at most n workers at once, across every label of one
`Workers`, and past that answers `ErrWorkersBusy` at once, never waiting:
waiting would hold up the actor, and deadlock it when a worker calls it
back. A worker is linked to its actor. It frees its place before its one
reply, including on panic ("panic: …") or `runtime.Goexit`. If spawning
fails or panics, the caller gives the place back once and fn never runs,
even if proc starts the worker.

- **Enforced by:** `Workers.ReplyLater`
- **Guards:** TestReplyLaterAnswersBesideTheActor, TestWorkersLabel,
  TestReplyLaterPanic, TestReplyLaterEndsWithTheActor,
  TestReplyLaterSpawnFails, TestReplyLaterSpawnPanics,
  TestWorkerReleasesBeforeItsOnlyReply, TestReplyLaterGoexit
- **Broken on purpose:** `ReplyLater` waited for a place:
  TestReplyLaterAnswersBesideTheActor, TestWorkersLabel hung. A panic
  answered nothing: TestReplyLaterPanic hung. Workers were not linked:
  TestReplyLaterEndsWithTheActor. A failed spawn kept its place: nothing
  failed; TestReplyLaterSpawnFails gained an actor of another node sharing
  the `Workers`. The place was given back in a `defer` whenever the spawn
  did not return, and so twice when a hook's panic left the worker running:
  nothing failed, and TestReplyLaterSpawnPanics, written for it, hangs. It
  was given back only on the spawn's error, and so never when the logger
  panicked before the worker started: TestReplyLaterSpawnPanics. A worker
  replied twice or freed its place after replying:
  TestWorkerReleasesBeforeItsOnlyReply. A worker that called `runtime.Goexit`
  tried to reply without an error: TestReplyLaterGoexit.

## I20 Only a child's current monitor reports its exit

A `Down` is a child's exit only when it is of the monitor the supervisor
holds of the child's current process: one of a process the supervisor
stopped or replaced changes nothing.

- **Enforced by:** `exited`
- **Guards:** TestStaleDownIsIgnored
- **Broken on purpose:** any `Down` was taken for the first running child's:
  TestStaleDownIsIgnored panicked. `stop` left the child monitored: nothing
  failed, as `exited` ignores the `Down` of a monitor it no longer holds,
  so `stop`'s `Demonitor` only spares the message.

## I21 A child is registered under the name its spec has when it starts

A child is registered under its `ChildSpec`'s `Name` as the supervisor
holds it at each start, not the name the spec was built with: a copy
renamed after, a factory's of a template say, registers under its new
name, and one renamed to "" registers nothing, whatever `proc.WithName`
its options hold. The names I08, I10 and I14 speak of are these.

- **Enforced by:** `supervisor.start`, which passes `k.spec.Name` to the
  spec's `start`; `childOpts`, which puts it after the child's options
- **Guards:** TestARenamedSpecRegistersItsNewName
- **Broken on purpose:** `ChildFunc` and `ChildSupervisor` registered the
  name they were built with: nothing failed, and
  TestARenamedSpecRegistersItsNewName was written. `ChildSupervisor`
  alone: TestARenamedSpecRegistersItsNewName. `childOpts` put the child's
  options last, so a `proc.WithName` among them won: nothing failed, and
  TestARenamedSpecRegistersItsNewName was extended.

## I22 Serve runs a contract's handler as Run runs a Handler

`Serve(h, call, message)` hands a call to `call` and a message sent
without one to `message`, each given `h`, and finds `Init`, `Terminate`,
`HandleDown` and `HandleExited` on `h`, as `Run` does; `h`'s own
`HandleCall` and `HandleMessage` are not called. The rest of the loop is
`Run`'s (I16, I17). `Serve` panics for a nil `call` or `message`, as `Run`
does for a `CallsOnly` handler without `HandleCall` (I18): a nil `call` is
not taken for no calls.

- **Enforced by:** `Serve`, `served`, `loop`, which finds the optional
  interfaces on the `h` it is given
- **Guards:** TestServe, TestServeRefusesANilFunction
- **Broken on purpose:** `Serve` gave `loop` no calls: TestServe. `loop`
  found the optional interfaces on what takes the messages, `served`, not
  on `h`, all four at once and each of them alone: TestServe, which was
  extended to trap exits when `HandleExited` alone failed nothing. `loop`
  handed a message to `h`'s own `HandleMessage` when it had one:
  TestServe. `Serve` took a nil `call`, whose actor panicked at its first
  call, or a nil `message`, whose actor panicked at its first message:
  nothing failed, and TestServeRefusesANilFunction was written, which
  fails for each.

## I23 A handler's context is its message's

`HandleMessage` and `HandleCall` are handed the message's context over the
actor's: its sender, its metadata, and a call's deadline; `proc.Self` of it
is the actor. A call's context ends as `HandleCall` returns. `Init` is handed the actor's `Context`. `Later` of a call's
context answers that call, and of another context `proc.ErrNotCall`; a call
kept for later is answered `proc.ErrNoProc` if the actor exits first.
`Workers.ReplyLater`'s `fn` is handed the call's context over the
worker's, `proc.Self` of it the worker, and `Pending.Context` is the
call's over the parent it is given.

- **Enforced by:** `message`, `call` (its cancel) and `callContext`,
  `Later`, `Pending.Reply`, `Pending.Context`; `Workers.ReplyLater`
  (`callOf`)
- **Guards:** TestAHandlersContextIsItsMessages, TestCallContextEndsBeforeReply
- **Broken on purpose:** `message` handed the actor's `Context`:
  TestAHandlersContextIsItsMessages. `call` handed the message's context
  without the call: TestRunLifecycle hung, its call answered later never
  answered. `ReplyLater` handed `fn` the worker's `Context` alone:
  TestAHandlersContextIsItsMessages. `Pending.Context` returning its
  parent: TestAHandlersContextIsItsMessages. `call` left the context of a call
  with no deadline to the actor's end: TestAHandlersContextIsItsMessages.

## I24 A handler method of another signature is refused

`Run` and `Serve` panic for a handler with a method named as one of the
optional interfaces' (`Init`, `Terminate`, `HandleDown`, `HandleExited`,
and for `Run` `HandleCall`) that takes a `*proc.Process` first and is not
the interface's: the loop finds them by type assertion, and would never
call it. A method of such a name taking anything else is the handler's
own, and is left alone. A nil handler is refused by name.

- **Enforced by:** `optional` (`isProcess`), from `Run` and `loop`
- **Guards:** TestAMistypedMethodPanics, TestAHandlersOwnMethodIsLeftAlone
- **Broken on purpose:** accepting process-first methods:
  TestAMistypedMethodPanics. Refusing any method of the name:
  TestAHandlersOwnMethodIsLeftAlone, on `list.List`'s `Init`; and
  `isProcess` not checking the package: the same, on the test's own
  `*Process[int]`. Nor the name: nothing failed, and the same, given a
  method that takes a `*proc.Node`, fails.


## I25 Children waits for the exit of a gone child

A supervisor restarts a child as it handles the child's `Down`, before its
next message, and answers `Children` only once it has handled the exit of
every running child whose process has gone. So once proc's `Node.Wait` on
a child returns, with its reason or `ErrNoProc`, the child is out of the
registry (proc's I34), and `Children` lists what replaced it.

- **Enforced by:** `run` handles a `Down` with `exited` before the next
  message; `exited` resumes any pending starts before returning;
  `whichChildren` holds the call, and `answerHeld` answers it after each
  `Down`
- **Guards:** TestACallAfterAChildsExitSeesItRestarted,
  TestChildrenWaitsForTheDownOfAGoneChild
- **Broken on purpose:** `restart` returning before `resume`, the child
  left pending: TestACallAfterAChildsExitSeesItRestarted, and others.
  `whichChildren` answering at once: TestChildrenWaitsForTheDownOfAGoneChild,
  which lists the gone child's PID as running. `answerHeld` answering only
  the first held call: the same, whose second `Children` waits for good.

## I26 A ChildInstance keeps its own state across restarts

Each child built from the same spec gets its own function and options.
A restart reuses them only after the previous process exits, even for
an anonymous child past its `Shutdown`.

- **Enforced by:** `start` builds `kid.spec.start` once; `stop` keeps a
  `ChildInstance` in `kid.left` until its `Down`, which resumes the restart
- **Guards:** TestChildInstanceKeepsItsOwnState,
  TestAnonymousInstanceWaitsForItsPreviousProcess
- **Broken on purpose:** Building on each start: TestChildInstanceKeepsItsOwnState.
  Letting the anonymous process go: TestAnonymousInstanceWaitsForItsPreviousProcess.

## What this map leaves open

- Timing: the suite runs in synctest bubbles, where time stands still while
  anything can run. A race the bubble hides is what the nightly stress run,
  25 times on 1, 2, 4 and 8 CPUs, is for.
