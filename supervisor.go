package actor

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/emptypb"

	actorv1 "braid.services/actor/proto/braid/actor/v1"
	"braid.services/proc"
)

// Strategy says which children a supervisor restarts when one exits.
type Strategy uint8

const (
	// OneForOne restarts only the child that exited.
	OneForOne Strategy = iota
	// OneForAll stops every other child and restarts them all.
	OneForAll
	// RestForOne restarts the child and every child started after it.
	RestForOne
)

var strategies = [...]string{"one_for_one", "one_for_all", "rest_for_one"}

func (s Strategy) String() string { return enumName(strategies[:], int(s), "Strategy") }

// Restart says when a child is restarted.
type Restart uint8

const (
	// Permanent children are always restarted.
	Permanent Restart = iota
	// Transient children are restarted only after an abnormal exit: not
	// after "normal" or "shutdown".
	Transient
	// Temporary children are never restarted.
	Temporary
)

var restarts = [...]string{"permanent", "transient", "temporary"}

func (r Restart) String() string { return enumName(restarts[:], int(r), "Restart") }

// AutoShutdown says whether a supervisor ends itself when its significant
// children end (see ChildSpec.Significant). It then exits with reason
// "shutdown", after stopping its other children: a supervisor above it
// restarts it only if it is a permanent child there.
type AutoShutdown uint8

const (
	// NoAutoShutdown: the supervisor has no significant children.
	NoAutoShutdown AutoShutdown = iota
	// AnySignificant: the supervisor ends when any significant child does.
	AnySignificant
	// AllSignificant: the supervisor ends when all its significant children
	// have.
	AllSignificant
)

var autoShutdowns = [...]string{"never", "any_significant", "all_significant"}

func (a AutoShutdown) String() string { return enumName(autoShutdowns[:], int(a), "AutoShutdown") }

// enumName is v's entry in names, or type(v) for a value outside them: a
// String must not panic, whatever a Spec holds.
func enumName(names []string, v int, typ string) string {
	if v < len(names) {
		return names[v]
	}
	return typ + "(" + strconv.Itoa(v) + ")"
}

// Infinity, as a Shutdown, waits for a child to exit however long that
// takes. It is the default for a child that is itself a supervisor, which
// needs the time to stop its own children in order: a subtree that is still
// stopping must not be started again beside itself.
const Infinity time.Duration = -1

// ReasonMaxRestarts is the exit reason of a supervisor that restarted its
// children more often than Spec allows. It is abnormal, so the supervisor's
// own supervisor restarts it: that is how failure escalates.
const ReasonMaxRestarts = "max restarts"

type spawnFunc func(fn func(*proc.Process[proto.Message]) error, opts []proc.SpawnOption) (proc.PID, proc.Ref, error)

type childStart func(sup *proc.Process[proto.Message], name string) (proc.PID, proc.Ref, error)

// ChildSpec says how to start one child. Build it with Child, ChildFunc,
// ChildInstance or ChildSupervisor.
type ChildSpec struct {
	// Name is the child's name in the supervisor, and the name it is
	// registered under on the node, so it stays reachable across restarts
	// with proc.Named; it must be unique on the node. An empty Name
	// registers nothing: the child is anonymous, known by its PID, and a
	// supervisor can have any number of those.
	Name    string
	Restart Restart
	// Shutdown is how long the child has to exit once told to: 0 means the
	// supervisor's Spec.Shutdown for a worker, and Infinity for a child
	// that is a supervisor.
	Shutdown time.Duration
	// Significant children end their supervisor, as its Spec.AutoShutdown
	// says, when they end by themselves for good: a transient one that
	// exits with reason normal or shutdown, a temporary one that exits. A
	// permanent child cannot be significant, nor can the child of a
	// supervisor whose AutoShutdown is NoAutoShutdown.
	Significant bool
	// start spawns the child from sup, registered as name unless it is empty.
	start    childStart
	newStart func() childStart // builds start once per child, not per restart
	subtree  *Spec
}

// WithRestart returns a copy of c with restart policy r.
func (c ChildSpec) WithRestart(r Restart) ChildSpec {
	c.Restart = r
	return c
}

// WithShutdown returns a copy of c that has d to exit once told to, or as
// long as it takes with Infinity.
func (c ChildSpec) WithShutdown(d time.Duration) ChildSpec {
	c.Shutdown = d
	return c
}

// WithSignificant returns a copy of c that is significant, or not.
func (c ChildSpec) WithSignificant(significant bool) ChildSpec {
	c.Significant = significant
	return c
}

// ChildFunc is a child that runs fn, registered under the spec's Name, if
// it is not empty, when it starts. opts are for the child: a proc.WithName
// among them is overridden, and proc.LinkChild is not one of them.
func ChildFunc[M proto.Message](name string, fn func(*proc.Process[M]) error, opts ...proc.SpawnOption) ChildSpec {
	return ChildSpec{Name: name, start: func(sup *proc.Process[proto.Message], name string) (proc.PID, proc.Ref, error) {
		a, ref, err := sup.SpawnMonitor[M](fn, childOpts(name, opts)...)
		return a.PID(), ref, err
	}}
}

// ChildInstance is like ChildFunc, but the supervisor calls build once per
// child and reuses its function and options on restart. They can share state
// private to that child, even when the spec is used more than once. A restart
// waits for the previous process to exit even if the child is anonymous.
// build runs on the supervisor's goroutine and must not block.
func ChildInstance[M proto.Message](name string, build func() (func(*proc.Process[M]) error, []proc.SpawnOption)) ChildSpec {
	if build == nil {
		return ChildSpec{Name: name}
	}
	return ChildSpec{Name: name, newStart: func() childStart {
		fn, opts := build()
		return ChildFunc(name, fn, opts...).start
	}}
}

// Child is a child that runs a Handler, built afresh by newHandler at every
// start so a restart begins from a clean state:
//
//	actor.Child("orders", func() *Orders { return &Orders{repo: repo} })
//
// name and opts are as for ChildFunc.
func Child[M proto.Message, H Handler[M]](name string, newHandler func() H, opts ...proc.SpawnOption) ChildSpec {
	return ChildFunc(name, func(p *proc.Process[M]) error { return Run[M](newHandler())(p) }, opts...)
}

// ChildSupervisor is a child that is itself a supervisor. Its Shutdown is
// Infinity unless set: stopping it waits for its whole subtree. opts are
// for the child supervisor, as Supervise's are, but for a proc.WithName,
// which its Name overrides, and proc.LinkChild, which is not one of them.
// It copies spec's children and factories.
func ChildSupervisor(name string, spec Spec, opts ...proc.SpawnOption) ChildSpec {
	spec.Children = slices.Clone(spec.Children)
	spec.Factories = maps.Clone(spec.Factories)
	return ChildSpec{Name: name, subtree: &spec, start: func(sup *proc.Process[proto.Message], name string) (proc.PID, proc.Ref, error) {
		return startSupervisor(sup.Node(), spec, childOpts(name, opts), func(fn func(*proc.Process[proto.Message]) error, o []proc.SpawnOption) (proc.PID, proc.Ref, error) {
			a, ref, err := sup.SpawnMonitor[proto.Message](fn, o...)
			return a.PID(), ref, err
		})
	}}
}

// childOpts are opts, then what the supervisor sets whatever they say: the
// child's name, none if it is empty, and a link to its supervisor, a
// safeguard beside the orderly stop the supervisor makes when it ends. opts
// must not hold proc.LinkChild: the supervisor, which does not trap exits,
// would end whenever the child did.
func childOpts(name string, opts []proc.SpawnOption) []proc.SpawnOption {
	return slices.Concat(opts, []proc.SpawnOption{proc.WithName(name), proc.LinkParent()})
}

// Spec describes a supervisor.
type Spec struct {
	Strategy Strategy
	// MaxRestarts within Within is how many restarts the supervisor makes
	// before giving up and exiting with ReasonMaxRestarts. Zero means 3;
	// a negative value means none.
	MaxRestarts int
	// Within defaults to 5s and must not be negative.
	Within time.Duration
	// Shutdown is how long a worker child has to exit once told to, unless
	// its ChildSpec says otherwise: 5s if zero. A child supervisor has
	// Infinity unless its ChildSpec says otherwise. proc cannot kill a
	// goroutine, so a child that outlives its Shutdown is reported and left
	// behind. A named child, a child supervisor or a ChildInstance is kept
	// until it exits: a restart that reaches it, or the supervisor's own
	// end, waits for it.
	Shutdown time.Duration
	// AutoShutdown says whether the supervisor ends itself when its
	// significant children end.
	AutoShutdown AutoShutdown
	// Children start in order and stop in reverse order. StartChild and
	// StartChildFrom add more, after them.
	Children []ChildSpec
	// Factories are the children StartChildFrom can ask the supervisor for,
	// from any node, by name: each builds a child spec from an argument that
	// crossed the wire, with Go functions and dependencies of this node.
	Factories map[string]Factory
}

// Factory builds a child spec from an argument, on the supervisor's node, for
// StartChildFrom. Build it with ChildFactory, and name it in Spec.Factories.
type Factory struct {
	build func(arg proto.Message) (ChildSpec, error)
}

// ChildFactory is a Factory whose argument is an A: fn builds the spec of the
// child to start from it, as Child, ChildFunc or ChildSupervisor would, or
// refuses with an error. StartChildFrom returns that error as its own, a
// *proc.RemoteError that is fn's error to errors.Is, so fn is where
// admission goes, with an error per reason a caller tells apart:
//
//	actor.Spec{Factories: map[string]actor.Factory{
//		"peer": actor.ChildFactory(func(j *roomspb.Join) (actor.ChildSpec, error) {
//			if media.Full() {
//				return actor.ChildSpec{}, ErrFull // the caller tries another node
//			}
//			return actor.Child("peer:"+j.GetPeer(), func() *Peer { return &Peer{join: j, media: media} }).
//				WithRestart(actor.Temporary), nil
//		}),
//	}}
//
// An argument of another type is refused.
func ChildFactory[A proto.Message](fn func(A) (ChildSpec, error)) Factory {
	return Factory{build: func(arg proto.Message) (ChildSpec, error) {
		a, ok := arg.(A)
		if !ok {
			return ChildSpec{}, fmt.Errorf("actor: StartChildFrom: the factory takes %v, not %s", reflect.TypeFor[A](), proto.MessageName(arg))
		}
		return fn(a)
	}}
}

func (s Spec) validate(seen map[string]bool) error {
	switch {
	case int(s.Strategy) >= len(strategies):
		return fmt.Errorf("actor: unknown %v", s.Strategy)
	case int(s.AutoShutdown) >= len(autoShutdowns):
		return fmt.Errorf("actor: unknown %v", s.AutoShutdown)
	case s.Within < 0:
		return fmt.Errorf("actor: negative Within %v", s.Within)
	case s.Shutdown < 0 && s.Shutdown != Infinity:
		return fmt.Errorf("actor: Shutdown %v is neither positive nor Infinity", s.Shutdown)
	}
	for i, c := range s.Children {
		if c.Name != "" {
			if seen[c.Name] {
				return fmt.Errorf("actor: child %d: two children named %q", i, c.Name)
			}
			seen[c.Name] = true
		}
		if err := s.validateChild(c, seen); err != nil {
			return fmt.Errorf("actor: child %d: %w", i, err)
		}
	}
	for name, f := range s.Factories {
		switch {
		case name == "":
			return errors.New("actor: a factory with no name")
		case f.build == nil:
			return fmt.Errorf("actor: factory %q: build it with ChildFactory", name)
		}
	}
	return nil
}

// validateChild checks c after its name has been reserved.
func (s Spec) validateChild(c ChildSpec, seen map[string]bool) error {
	switch {
	case c.start == nil && c.newStart == nil:
		return errors.New("build it with Child, ChildFunc, ChildInstance or ChildSupervisor")
	case int(c.Restart) >= len(restarts):
		return fmt.Errorf("%s: unknown %v", labelOf(c.Name), c.Restart)
	case c.Shutdown < 0 && c.Shutdown != Infinity:
		return fmt.Errorf("%s: Shutdown %v is neither positive nor Infinity", labelOf(c.Name), c.Shutdown)
	case c.Significant && c.Restart == Permanent:
		return fmt.Errorf("%s: a permanent child cannot be significant", labelOf(c.Name))
	case c.Significant && s.AutoShutdown == NoAutoShutdown:
		return fmt.Errorf("%s: significant, but the supervisor has no AutoShutdown", labelOf(c.Name))
	}
	if c.subtree != nil {
		return c.subtree.validate(seen)
	}
	return nil
}

// labelOf names a child in messages: by its name, or as anonymous.
func labelOf(name string) string {
	if name == "" {
		return "an anonymous child"
	}
	return strconv.Quote(name)
}

// Supervise starts a supervisor on n and its children, in order. It returns
// once they have all started, or with the first error, after stopping those
// already started. opts apply to the supervisor itself (a name, a label).
func Supervise(n *proc.Node, spec Spec, opts ...proc.SpawnOption) (proc.PID, error) {
	if err := spec.validate(map[string]bool{}); err != nil {
		return proc.PID{}, err
	}
	pid, _, err := startSupervisor(n, spec, opts, func(fn func(*proc.Process[proto.Message]) error, o []proc.SpawnOption) (proc.PID, proc.Ref, error) {
		a, err := n.Spawn(fn, o...)
		return a.PID(), proc.Ref{}, err
	})
	return pid, err
}

func startSupervisor(n *proc.Node, spec Spec, opts []proc.SpawnOption, spawn spawnFunc) (proc.PID, proc.Ref, error) {
	if spec.MaxRestarts == 0 {
		spec.MaxRestarts = 3
	}
	spec.Within = cmp.Or(spec.Within, 5*time.Second)
	spec.Shutdown = cmp.Or(spec.Shutdown, 5*time.Second)
	s := &supervisor{spec: spec, ready: make(chan error, 1)}
	for _, c := range spec.Children {
		s.kids = append(s.kids, &kid{spec: c})
	}
	opts = append([]proc.SpawnOption{proc.WithLabel("supervisor"), proc.WithInspect(s.inspect)}, opts...)
	pid, ref, err := spawn(s.run, opts)
	if err != nil {
		return proc.PID{}, proc.Ref{}, err
	}
	if err := <-s.ready; err != nil {
		// Rollback and the supervisor's own name must be done before retry.
		_, _ = n.Wait(context.Background(), pid)
		return proc.PID{}, proc.Ref{}, err
	}
	return pid, ref, nil
}

// requests holds the child specs StartChild hands to supervisors, by id: a
// spec holds Go functions, which no message can carry.
var (
	requests  sync.Map
	requestID atomic.Uint64
)

// StartChild adds spec to the supervisor sup and starts the child, after
// the children sup has already: it returns once the child has started. from
// is who asks, the Node or a Process, as for proc.Addr.Call, and must be
// on sup's node: a spec holds Go functions, which no message can carry, and
// sup refuses a caller of another node. The child is sup's like the others,
// except that once it ends for good (it is temporary, or transient and ended
// normally, or StopChild stopped it), sup forgets it. Anonymous children,
// with an empty Name, are how a supervisor keeps a pool of workers, each
// started as it is needed.
//
// When sup has a child of spec's name already, that child decides:
//   - running: nothing starts, and StartChild returns the child's PID with
//     ErrAlreadyStarted, so a caller that means to start a named child
//     unless it runs takes the PID either way;
//   - exited, its exit not yet handled: the call waits until sup has
//     handled it, which restarts the child, forgets it or leaves it ended,
//     and is then answered as this list says;
//   - added by StartChild, or stopped by StopChild, with an old process
//     that holds the name past its Shutdown: ErrBusy, to make again once
//     that process has exited;
//   - of sup's Spec, and ended for good: spec is refused, as a second child
//     of the name.
//
// While a restart of sup's waits for an old process to exit, a StartChild
// that would add a child is answered ErrBusy.
//
// The spec is checked as in Spec, and a child that fails to start is an
// error, which sup does not count as a restart. sup's errors come back as
// *proc.RemoteError, which is ErrBusy to errors.Is when sup was busy. If
// ctx ends first, the child may still start.
//
// From a handler, pass its ctx and proc.Self(ctx): ctx ends when the
// process is told to exit, and a supervisor that is stopping the caller
// may hold a call until it is done or answers ErrBusy.
func StartChild(ctx context.Context, from proc.Caller, sup proc.Target, spec ChildSpec) (proc.PID, error) {
	id := requestID.Add(1)
	requests.Store(id, spec)
	defer requests.Delete(id)
	return startCall(ctx, from, sup, &actorv1.Control{Op: &actorv1.Control_Start{Start: id}})
}

// startCall asks sup to start a child, and returns the PID it answers with.
func startCall(ctx context.Context, from proc.Caller, sup proc.Target, req *actorv1.Control) (proc.PID, error) {
	r, err := proc.AddrOf[proto.Message](sup).Call[*actorv1.Started](ctx, from, req)
	if err != nil {
		return proc.PID{}, err
	}
	pid := proc.PIDFromProto(r.GetPid())
	if r.GetAlready() {
		return pid, ErrAlreadyStarted
	}
	return pid, nil
}

// ErrAlreadyStarted is StartChild's and StartChildFrom's error when the
// supervisor has a child of the spec's name running already. They return
// that child's PID with it.
var ErrAlreadyStarted = errors.New("actor: a child of that name is running already")

// StartChildFrom asks the supervisor sup, which may run on another node, to
// start the child its factory named factory builds from arg (see
// Spec.Factories), after the children sup has already, and returns once the
// child has started. It is StartChild for a caller on any node: arg is
// data, which the factory, on sup's node, turns into a spec. The child is
// sup's as one StartChild added is, forgotten once it ends for good.
//
// StartChildFrom places no watch. A caller that is to hear of the child's
// exit monitors the PID it returns, or links to it, as with any process: a
// child that has exited by the time the watch reaches it is then a Down, or
// an exit signal, with noproc, not its reason. sup itself watches the child
// from before it runs, and restarts it as its spec says.
//
// A child of the spec's name is answered as StartChild says. So when an
// answer is lost, a link that broke or a ctx that ended, a named child may
// have started unknown to the caller, and starting it again finds it. An
// anonymous child has no name to be found by: sup lists it (Children), and
// it runs until it ends.
//
//	pid, err := actor.StartChildFrom(ctx, proc.Self(ctx), sup, "peer", &roomspb.Join{Peer: id})
//	switch {
//	case errors.Is(err, ErrFull):
//		return placeElsewhere(ctx, id)
//	case err != nil && !errors.Is(err, actor.ErrAlreadyStarted):
//		return err
//	}
//	ref := proc.Self(ctx).Monitor(pid) // its Down comes when pid exits, with noproc if it has
//
// The factory's refusal is the error, as the factory returned it, which
// errors.Is tells apart; ErrNoFactory when sup has no factory of that name.
// The other errors are StartChild's.
func StartChildFrom(ctx context.Context, from proc.Caller, sup proc.Target, factory string, arg proto.Message) (proc.PID, error) {
	a, err := anypb.New(arg)
	if err != nil {
		return proc.PID{}, fmt.Errorf("actor: StartChildFrom: %w", err)
	}
	return startCall(ctx, from, sup, &actorv1.Control{Op: &actorv1.Control_StartFrom{StartFrom: &actorv1.StartFrom{Factory: factory, Arg: a}}})
}

// ErrNoFactory is StartChildFrom's error when the supervisor has no factory
// of that name.
var ErrNoFactory = errors.New("actor: StartChildFrom: the supervisor has no factory of that name")

// StopChild stops child, a running child of the supervisor sup, and makes
// sup forget it: it is not restarted, whatever its Restart, and a strategy
// no longer counts it, until sup itself is started again from its Spec. A
// significant child stopped this way does not end sup. sup may run on
// another node. from is who asks, as for StartChild; from a handler, pass
// its ctx as StartChild says.
func StopChild(ctx context.Context, from proc.Caller, sup proc.Target, child proc.PID) error {
	_, err := proc.AddrOf[proto.Message](sup).Call[*emptypb.Empty](ctx, from, &actorv1.Control{Op: &actorv1.Control_Stop{Stop: child.Proto()}})
	return err
}

// ChildInfo is one of a supervisor's children, as Children reports it.
type ChildInfo struct {
	// Name is the child's name in the supervisor, and on the node; empty
	// for an anonymous child.
	Name string
	// PID is the child's process while it runs, and zero while it does not:
	// it has ended for good, or it is Restarting.
	PID proc.PID
	// Restarting reports that a restart owes the child a start, which waits
	// for a previous process, the child's own or an earlier child's, to exit.
	Restarting bool
	Restart    Restart
	// Restarts is how many times the supervisor has restarted the child.
	Restarts int
	// Supervisor reports that the child is a supervisor itself.
	Supervisor bool
}

// Children asks the supervisor sup which children it has, in the order it
// starts them: those of its Spec, then those StartChild added, until they
// end for good. It reports them as sup knows them when it answers, so a
// child that has just exited may still be listed as running until sup has
// handled its exit, and the list is out of date as soon as it is taken: to
// start a named child unless it runs, call StartChild rather than look here
// first. sup answers once it has handled the exit of every running child
// whose process has gone, restarting it as its spec says: so once proc's
// Node.Wait on a child returns, Children lists what replaced it. sup may
// run on another node. from is who asks, as for StartChild; from a handler,
// pass its ctx as StartChild says.
func Children(ctx context.Context, from proc.Caller, sup proc.Target) ([]ChildInfo, error) {
	r, err := proc.AddrOf[proto.Message](sup).Call[*actorv1.Children](ctx, from, &actorv1.Control{Op: &actorv1.Control_WhichChildren{WhichChildren: &emptypb.Empty{}}})
	if err != nil {
		return nil, err
	}
	out := make([]ChildInfo, 0, len(r.GetChildren()))
	for _, c := range r.GetChildren() {
		out = append(out, ChildInfo{
			Name:       c.GetName(),
			PID:        proc.PIDFromProto(c.GetPid()), // the zero PID unless it runs
			Restarting: c.GetRestarting(),
			Restart:    Restart(c.GetRestart() - 1),
			Restarts:   int(c.GetRestarts()),
			Supervisor: c.GetSupervisor(),
		})
	}
	return out, nil
}

type childState uint8

const (
	stopped childState = iota
	running
	awaitingDown // a group restart needs the original exit reason
	pending      // a restart owes this child a start
)

type kid struct {
	spec     ChildSpec
	pid      proc.PID
	ref      proc.Ref
	state    childState
	dynamic  bool // forgotten once it will not run again
	restarts int
	// left is the child's previous process, if it outlived its Shutdown
	// and still holds its name or state; leftRef monitors it. A restart
	// that reaches the child waits for its Down, as does the supervisor's
	// own end.
	left    proc.PID
	leftRef proc.Ref
}

func (k *kid) name() string { return cmp.Or(k.spec.Name, k.pid.String()) }

func (k *kid) over() bool { return k.dynamic && k.state == stopped }

// monitored reports whether the original Down still decides the child's fate.
func (k *kid) monitored() bool { return k.state == running || k.state == awaitingDown }

// gone reports whether the process has exited but its Down is still due.
func (s *supervisor) gone(k *kid) bool {
	if !k.monitored() {
		return false
	}
	_, alive := s.p.Node().Process(k.pid)
	return !alive
}

// supervisor state is touched only by its own process's goroutine,
// including inspect, which proc runs inside Receive.
type supervisor struct {
	spec    Spec
	p       *proc.Process[proto.Message]
	kids    []*kid
	history []time.Time               // restarts within the window
	saved   []proc.Msg[proto.Message] // taken from the mailbox while waiting (see await)
	held    []heldControl             // calls waiting for a gone child's Down (see startChild, whichChildren)
	ready   chan error
	once    sync.Once
}

// heldControl is a call answerHeld answers afresh: a StartChild or
// StartChildFrom of spec, or a Children.
type heldControl struct {
	m     proc.Msg[proto.Message]
	spec  ChildSpec
	which bool // a Children
}

var errAborted = errors.New("actor: supervisor exited while starting")

func (s *supervisor) signal(err error) { s.once.Do(func() { s.ready <- err }) }

func (s *supervisor) run(p *proc.Process[proto.Message]) error {
	s.p = p
	defer s.signal(errAborted) // a no-op once start has reported
	defer s.stopAll()
	for i, k := range s.kids {
		if err := s.start(k); err != nil {
			err = fmt.Errorf("actor: start child %d, %s: %w", i, labelOf(k.spec.Name), err)
			s.signal(err)
			return err
		}
	}
	s.signal(nil)
	for {
		m, err := s.next()
		if err != nil {
			return err
		}
		switch {
		case m.Down != nil:
			if err := s.exited(*m.Down); err != nil {
				return err
			}
			s.forget()
			s.answerHeld()
		case m.IsCall():
			s.control(m)
		}
	}
}

// answerHeld answers afresh the calls held for a child that had gone (see
// startChild, whichChildren).
func (s *supervisor) answerHeld() {
	held := s.held
	s.held = nil
	for _, h := range held {
		if h.which {
			s.whichChildren(h.m)
			continue
		}
		s.startChild(h.m, h.spec)
	}
}

// next is what the supervisor handles next: what it saved while waiting,
// then its mailbox. Told to exit, it handles nothing more: await passes over
// the exit that ReceiveTimeout reports, and may have saved messages since.
func (s *supervisor) next() (proc.Msg[proto.Message], error) {
	if err := context.Cause(s.p.Context()); err != nil {
		return proc.Msg[proto.Message]{}, err
	}
	if len(s.saved) > 0 {
		m := s.saved[0]
		s.saved = s.saved[1:]
		return m, nil
	}
	return s.p.Receive()
}

// refuse answers the call m with ErrBusy. An answer to another node may wait
// for a dial to it, which must not hold up a stop: it goes from a goroutine.
func (s *supervisor) refuse(m proc.Msg[proto.Message]) {
	if m.From.Node == s.p.Node().ID().Name {
		_ = m.Reply(nil, ErrBusy)
		return
	}
	go func() { _ = m.Reply(nil, ErrBusy) }()
}

// refuseCalls frees callers a slow stop might itself be waiting for.
func (s *supervisor) refuseCalls() {
	for _, h := range s.held {
		s.refuse(h.m)
	}
	s.held = nil
	s.saved = slices.DeleteFunc(s.saved, func(m proc.Msg[proto.Message]) bool {
		if !m.IsCall() {
			return false
		}
		s.refuse(m)
		return true
	})
}

// busyAfter, 100ms, is how long a wait for a child goes before the
// supervisor answers the calls it holds with ErrBusy. ErrBusy's doc gives
// the value: change the two together.
const busyAfter = 100 * time.Millisecond

// ErrBusy is what a supervisor answers when a child's old process has yet
// to exit: a StartChild while a restart waits for one, or of a name one
// holds past its Shutdown, and any call, StartChild, StopChild and Children
// included, once the supervisor has waited 100ms for a child to exit. Try
// again. A supervisor told to exit answers so within 100ms while it stops its
// children, and a call made once it has exited fails with proc.ErrNoProc.
var ErrBusy = errors.New("actor: the supervisor is waiting for a child to exit; try again")

func (s *supervisor) start(k *kid) error {
	if k.spec.start == nil {
		k.spec.start = k.spec.newStart()
	}
	pid, ref, err := k.spec.start(s.p, k.spec.Name)
	if err != nil {
		return err
	}
	k.pid, k.ref, k.state = pid, ref, running
	return nil
}

// control answers StartChild, StartChildFrom, StopChild and Children, the
// calls a supervisor takes.
func (s *supervisor) control(m proc.Msg[proto.Message]) {
	c, _ := m.Body.(*actorv1.Control)
	switch op := c.GetOp().(type) {
	case *actorv1.Control_Start:
		if m.From.Node != s.p.Node().ID().Name {
			_ = m.Reply(nil, errors.New("actor: StartChild: only from the supervisor's node"))
			return
		}
		v, ok := requests.LoadAndDelete(op.Start)
		if !ok {
			_ = m.Reply(nil, errors.New("actor: StartChild: no such request here; its caller gave up, or is on another node"))
			return
		}
		s.startChild(m, v.(ChildSpec))
	case *actorv1.Control_StartFrom:
		spec, err := s.build(op.StartFrom)
		if err != nil {
			_ = m.Reply(nil, err)
			return
		}
		s.startChild(m, spec)
	case *actorv1.Control_Stop:
		_ = m.Reply(&emptypb.Empty{}, s.stopChild(proc.PIDFromProto(op.Stop)))
	case *actorv1.Control_WhichChildren:
		s.whichChildren(m)
	default:
		_ = m.Reply(nil, errors.New("actor: a supervisor takes no calls but StartChild, StartChildFrom, StopChild and Children"))
	}
}

// build is the spec a StartChildFrom asks for, which its factory builds. The
// factory's error is the answer as it is, for its caller to tell apart.
func (s *supervisor) build(r *actorv1.StartFrom) (ChildSpec, error) {
	f, ok := s.spec.Factories[r.GetFactory()]
	if !ok {
		return ChildSpec{}, ErrNoFactory
	}
	arg, err := r.GetArg().UnmarshalNew()
	if err != nil {
		return ChildSpec{}, fmt.Errorf("actor: StartChildFrom: an argument of %q: %w", r.GetArg().GetTypeUrl(), err)
	}
	return f.build(arg)
}

// startChild answers the StartChild or StartChildFrom call m for spec, as
// StartChild's doc lists. A call for a child whose process has gone, its
// Down still queued, is held, and answered afresh (answerHeld) after the
// next Down, or StopChild that forgets a child. A call for a name held past
// its Shutdown (kid.left) is not held, as that process may never exit and
// may be the caller.
func (s *supervisor) startChild(m proc.Msg[proto.Message], spec ChildSpec) {
	var named *kid
	var busy bool
	for _, k := range s.kids {
		if spec.Name != "" && k.spec.Name == spec.Name {
			named = k
		}
		if k.state == pending || k.state == awaitingDown {
			busy = true
		}
	}
	switch {
	case named != nil && s.gone(named):
		s.held = append(s.held, heldControl{m: m, spec: spec})
	case named != nil && named.state == running:
		_ = m.Reply(&actorv1.Started{Pid: named.pid.Proto(), Already: true}, nil)
	case busy || named != nil && named.dynamic:
		_ = m.Reply(nil, ErrBusy)
	case named != nil:
		_ = m.Reply(nil, fmt.Errorf("actor: StartChild: two children named %q", spec.Name))
	default:
		pid, err := s.add(spec)
		if err != nil {
			_ = m.Reply(nil, err)
			return
		}
		_ = m.Reply(&actorv1.Started{Pid: pid.Proto()}, nil)
	}
}

// add starts a child whose own name is free. Only a subtree has more names to check.
func (s *supervisor) add(spec ChildSpec) (proc.PID, error) {
	var seen map[string]bool
	if spec.subtree != nil {
		seen = map[string]bool{spec.Name: true}
		for _, k := range s.kids {
			seen[k.spec.Name] = true
		}
	}
	if err := s.spec.validateChild(spec, seen); err != nil {
		return proc.PID{}, fmt.Errorf("actor: StartChild: %w", err)
	}
	k := &kid{spec: spec, dynamic: true}
	if err := s.start(k); err != nil {
		return proc.PID{}, fmt.Errorf("actor: StartChild, %s: %w", labelOf(spec.Name), err)
	}
	s.kids = append(s.kids, k)
	return k.pid, nil
}

// whichChildren waits for every gone child's Down (I25).
func (s *supervisor) whichChildren(m proc.Msg[proto.Message]) {
	if slices.ContainsFunc(s.kids, s.gone) {
		s.held = append(s.held, heldControl{m: m, which: true})
		return
	}
	_ = m.Reply(s.children(), nil)
}

// children lists all but forgotten children whose processes are still exiting.
func (s *supervisor) children() *actorv1.Children {
	out := &actorv1.Children{}
	for _, k := range s.kids {
		if k.over() {
			continue
		}
		c := &actorv1.Child{
			Name:       k.spec.Name,
			Restarting: k.state == pending,
			Restart:    actorv1.Restart(k.spec.Restart) + 1,
			Restarts:   uint32(k.restarts),
			Supervisor: k.spec.subtree != nil,
		}
		if k.state == running {
			c.Pid = k.pid.Proto()
		}
		out.Children = append(out.Children, c)
	}
	return out
}

func (s *supervisor) stopChild(pid proc.PID) error {
	for i, k := range s.kids {
		if k.state == running && k.pid == pid {
			s.stop(k)
			if k.left.IsZero() {
				s.kids = slices.Delete(s.kids, i, i+1)
				s.answerHeld() // what waited for its Down: with the monitor gone, none may come
			} else {
				// Kept until it has exited, which the supervisor's end
				// waits for, then forgotten.
				k.dynamic = true
			}
			return nil
		}
	}
	return fmt.Errorf("actor: StopChild: %v is not a running child of this supervisor", pid)
}

// exited handles the Down of a child, or of a child's previous process
// that outlived its Shutdown.
func (s *supervisor) exited(d proc.Down) error {
	for i, k := range s.kids {
		if k.leftRef == d.Ref { // zero, which no Down has, unless a process was left
			k.left, k.leftRef = proc.PID{}, proc.Ref{}
			return s.resume() // its name is free: a restart waiting on it goes on
		}
		if !k.monitored() || k.ref != d.Ref {
			continue
		}
		switch {
		case !restartable(k.spec.Restart, d.Reason):
			k.state = stopped
			if k.spec.Significant && (s.spec.AutoShutdown == AnySignificant || !s.significantLeft()) {
				return &proc.ExitError{Reason: proc.ReasonShutdown}
			}
		case k.state == awaitingDown:
			k.state = pending // already counted in the group
		default:
			if err := s.restart(i); err != nil {
				return err
			}
		}
		return s.resume()
	}
	return nil // a child already stopped or replaced
}

// significantLeft reports whether a significant child is running, or due
// to run again.
func (s *supervisor) significantLeft() bool {
	return slices.ContainsFunc(s.kids, func(k *kid) bool { return k.spec.Significant && k.state != stopped })
}

// forget drops the children StartChild added that will not run again, once
// no process of theirs is left.
func (s *supervisor) forget() {
	s.kids = slices.DeleteFunc(s.kids, func(k *kid) bool { return k.over() && k.left.IsZero() })
}

func restartable(r Restart, reason string) bool {
	switch r {
	case Permanent:
		return true
	case Transient:
		return reason != proc.ReasonNormal && reason != proc.ReasonShutdown
	}
	return false
}

// restart applies the strategy for child i, within the restart intensity.
func (s *supervisor) restart(i int) error {
	s.kids[i].state = pending
	now := time.Now()
	s.history = slices.DeleteFunc(s.history, func(t time.Time) bool { return now.Sub(t) >= s.spec.Within })
	s.history = append(s.history, now)
	if len(s.history) > s.spec.MaxRestarts {
		s.p.Log().Error("restart intensity reached, giving up", "child", s.kids[i].name(),
			"restarts", len(s.history), "within", s.spec.Within)
		return &proc.ExitError{Reason: ReasonMaxRestarts}
	}
	lo, hi := i, i+1
	switch s.spec.Strategy {
	case OneForAll:
		lo, hi = 0, len(s.kids)
	case RestForOne:
		hi = len(s.kids)
	}
	// Leave finished children stopped and earlier restart requests pending.
	for _, k := range slices.Backward(s.kids[lo:hi]) {
		if k.state != running {
			continue
		}
		if s.gone(k) {
			k.state = awaitingDown
			continue
		}
		s.stop(k)
		if k.spec.Restart != Temporary {
			k.state = pending
		}
	}
	return nil
}

// resume starts, in order, the children a restart owes a start. It stops at
// a child whose previous process outlived its Shutdown and still holds its
// name or state: its Down resumes it, and meanwhile the supervisor goes
// on handling its mailbox.
func (s *supervisor) resume() error {
retry:
	for {
		for j, k := range s.kids {
			switch k.state {
			case running, stopped:
				continue
			case awaitingDown:
				return nil
			}
			if !k.left.IsZero() {
				s.p.Log().Warn("restart waits for a child's previous process to exit", "child", k.name(), "pid", k.left)
				return nil
			}
			if err := context.Cause(s.p.Context()); err != nil {
				return err
			}
			k.restarts++
			if err := s.start(k); err != nil {
				s.p.Log().Error("restart failed", "child", k.name(), "err", err)
				if err := s.restart(j); err != nil {
					return err
				}
				continue retry
			}
		}
		return nil
	}
}

// stopAll stops the children in reverse order, then waits for those kept past Shutdown.
func (s *supervisor) stopAll() {
	for _, k := range slices.Backward(s.kids) {
		s.stop(k)
	}
	for _, k := range s.kids {
		if !k.left.IsZero() {
			s.await(k.left, Infinity)
		}
	}
}

// stop tells a running child to exit and waits for it to be gone, up to its
// shutdown time. A child still holding a name or state is monitored.
func (s *supervisor) stop(k *kid) {
	if k.state != running {
		return
	}
	k.state = stopped
	s.p.Demonitor(k.ref)
	_ = s.p.Exit(k.pid, proc.ReasonShutdown)
	shutdown := s.shutdownOf(k)
	if s.await(k.pid, shutdown) {
		return
	}
	s.p.Log().Warn("child did not exit in time", "child", k.name(), "pid", k.pid, "shutdown", shutdown)
	if k.spec.Name != "" || k.spec.subtree != nil || k.spec.newStart != nil {
		k.left, k.leftRef = k.pid, s.p.Monitor(k.pid)
	}
}

// await waits for pid to be gone, up to d or however long with Infinity,
// and reports whether it is: once Node.Wait returns, its name is free. It
// waits with Node.Wait rather than on the mailbox, because it also runs
// after the supervisor itself was told to exit, when Receive no longer
// waits. Between polls it checks the stop and deadline after each message.
func (s *supervisor) await(pid proc.PID, d time.Duration) bool {
	n := s.p.Node()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	gone := make(chan struct{})
	go func() {
		_, _ = n.Wait(ctx, pid) // returns once pid has exited, or with ctx
		close(gone)
	}()
	var timeout <-chan time.Time
	if d != Infinity {
		t := time.NewTimer(d)
		defer t.Stop()
		timeout = t.C
	}
	threshold := time.NewTimer(busyAfter)
	defer threshold.Stop()
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	busy := false
	for {
		if !busy {
			select {
			case <-threshold.C:
				busy = true
			case <-s.p.Context().Done(): // no call will be handled after the wait
				busy = true
			default:
			}
			if busy {
				s.refuseCalls()
			}
		}
		if m, err := s.p.ReceiveTimeout(0); err == nil {
			if busy && m.IsCall() {
				s.refuse(m)
			} else {
				s.saved = append(s.saved, m)
			}
			select {
			case <-gone:
				return true
			case <-timeout:
				return false
			default:
				continue
			}
		}
		select {
		case <-gone:
			return true
		case <-tick.C:
		case <-timeout:
			return false
		}
	}
}

// shutdownOf is how long k has to exit once told to.
func (s *supervisor) shutdownOf(k *kid) time.Duration {
	switch {
	case k.spec.Shutdown != 0:
		return k.spec.Shutdown
	case k.spec.subtree != nil:
		return Infinity
	}
	return s.spec.Shutdown
}

func (s *supervisor) inspect() map[string]string {
	out := map[string]string{
		"strategy": s.spec.Strategy.String(),
		"restarts": strconv.Itoa(len(s.history)) + "/" + strconv.Itoa(s.spec.MaxRestarts) + " in " + s.spec.Within.String(),
	}
	if s.spec.AutoShutdown != NoAutoShutdown {
		out["auto_shutdown"] = s.spec.AutoShutdown.String()
	}
	if len(s.spec.Factories) > 0 {
		out["factories"] = strings.Join(slices.Sorted(maps.Keys(s.spec.Factories)), " ")
	}
	for _, k := range s.kids {
		state := "stopped"
		switch {
		case k.monitored():
			state = k.pid.String()
		case k.state == pending && !k.left.IsZero():
			state = "waiting " + k.left.String()
		}
		out["child."+k.name()] = state + " " + k.spec.Restart.String() + " restarts=" + strconv.Itoa(k.restarts)
	}
	return out
}
