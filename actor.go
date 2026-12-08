// Package actor is optional structure on top of proc processes: a handler
// loop in the style of gen_server, supervisors that start children and
// restart what fails, and workers that answer calls while the actor goes
// on. It uses only proc's public API, so it can be ignored or replaced.
//
// An actor is a plain struct holding its dependencies, built by a
// constructor, so it fits a DI container. Its handlers take a context and
// the message, as a gRPC server's methods do:
//
//	type Orders struct{ repo *Repo }
//
//	func (o *Orders) HandleMessage(ctx context.Context, order *orderspb.Order) error { … }
//	func (o *Orders) HandleCall(ctx context.Context, order *orderspb.Order) (proto.Message, error) { … }
//
//	addr, err := node.Spawn(actor.Run(&Orders{repo: repo}), proc.WithName("orders"))
//
// A handler's ctx is the message's (proc.Msg.Context over the process's
// Context): it carries the sender's metadata and, for a call, ends at the
// caller's deadline, and it ends when the actor is told to exit. It carries
// the process too, which proc.Self returns, and the sender, proc.Sender.
// A handler is a plain method, so a test calls it with any context.
package actor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"strings"

	"google.golang.org/protobuf/proto"

	"braid.services/proc"
)

// Handler handles the messages sent to an actor whose mailbox holds M.
// Returning an error ends the actor with that error as its exit reason;
// ErrStop ends it normally.
type Handler[M proto.Message] interface {
	HandleMessage(ctx context.Context, msg M) error
}

// CallsOnly provides HandleMessage for an actor that only answers calls;
// embed it by value. A message sent to the actor with Send is logged at Warn
// and dropped, and the actor carries on, as gen_server's default handle_info
// does: a stray sender cannot crash it.
//
//	type Pricer struct {
//		actor.CallsOnly[*pricespb.Quote]
//		table *Table
//	}
//
//	func (pr *Pricer) HandleCall(ctx context.Context, q *pricespb.Quote) (proto.Message, error) { … }
//
//	addr, err := node.Spawn(actor.Run(&Pricer{table: table}))
//
// Run panics for an actor that embeds CallsOnly but has no HandleCall, which
// is what spawning Pricer{} rather than &Pricer{} gives.
type CallsOnly[M proto.Message] struct{}

// HandleMessage logs msg and drops it.
func (CallsOnly[M]) HandleMessage(ctx context.Context, msg M) error {
	Log(ctx).Warn("actor: dropped a message sent without a call", "from", proc.Sender(ctx), "type", proto.MessageName(msg))
	return nil
}

func (CallsOnly[M]) callsOnly() {}

// CallHandler answers calls: the returned message, or error, is the reply,
// and the actor carries on. Return ErrNoReply to answer later, through the
// Pending that Later(ctx) returns; ErrStop to reply and then stop.
//
// Without it, a call is answered with an error.
type CallHandler[M proto.Message] interface {
	HandleCall(ctx context.Context, req M) (proto.Message, error)
}

// DownHandler is told when a process the actor monitors exits. Without it,
// Downs are ignored.
type DownHandler interface {
	HandleDown(ctx context.Context, d proc.Down) error
}

// ExitedHandler is told when a process the actor is linked to exits, if the
// actor traps exits (proc.Self(ctx).SetTrapExit(true), in Init, say).
// Without it, those Exiteds are ignored. One from the actor's parent ends
// the actor all the same, with the parent's reason, as it ends a
// gen_server: an actor spawned with proc.LinkParent ends with its parent
// once it takes the parent's Exited, after the messages queued before it.
type ExitedHandler interface {
	HandleExited(ctx context.Context, e proc.Exited) error
}

// Initializer runs before the first message, with the process's Context.
// An error ends the actor before it handles anything, and Terminate is not
// called.
type Initializer interface {
	Init(ctx context.Context) error
}

// Terminator runs when the actor ends, however it ends: err is nil after
// ErrStop, the handler's error, an *proc.ExitError after Exit or the exit
// of a process it is linked to, context.Canceled when the node stops,
// "panic: …" (after which the panic continues, and proc reports it), or
// "goexit" when a handler called runtime.Goexit. Its ctx carries the
// process and is never done, as the process's Context may be by then:
// cleanup that waits sets its own timeout.
type Terminator interface {
	Terminate(ctx context.Context, err error)
}

// Log returns the logger of the process ctx belongs to (proc.Self), which
// adds its node, PID and label; slog.Default() for a context of no
// process, as a handler's test may give it.
func Log(ctx context.Context) *slog.Logger {
	if p := proc.Self(ctx); p != nil {
		return p.Log()
	}
	return slog.Default()
}

var (
	// ErrStop, returned from a handler, ends the actor normally. From
	// HandleCall, the reply is sent first.
	ErrStop = errors.New("actor: stop")
	// ErrNoReply, returned from HandleCall, means the actor will answer
	// later, through the Pending that Later returns.
	ErrNoReply = errors.New("actor: reply later")

	errGoexit = errors.New(proc.ReasonGoexit)
)

// Run turns a Handler into a process function, for Node.Spawn,
// Process.Spawn or Process.SpawnMonitor. It panics for a handler with a
// method named as one of the optional interfaces' but of another
// signature, which the loop would never call.
func Run[M proto.Message](h Handler[M]) func(*proc.Process[M]) error {
	calls, _ := h.(CallHandler[M])
	if _, ok := h.(interface{ callsOnly() }); ok && calls == nil {
		panic(fmt.Sprintf("actor: %T embeds CallsOnly but has no HandleCall; with a pointer receiver, pass a pointer", h))
	}
	mistyped(h, "HandleCall", calls != nil, "HandleCall(ctx context.Context, req M) (proto.Message, error)")
	return loop(h, calls, h)
}

// Serve turns h into a process function as Run does, but hands its calls
// to call and the messages sent to it without one to message: the
// dispatch protoc-gen-braid writes for a contract, whose handler interface
// h implements, and which its Run<S> hands here. Serve panics for a nil
// call or message: a nil call is not taken for an actor without calls; and
// for a lifecycle method of another signature, as Run does. h's
// Init, Terminate, HandleDown and HandleExited, if it has them, run as
// under Run; its own HandleCall and HandleMessage, if it has them, do not.
func Serve[M proto.Message, H any](h H, call func(H, context.Context, M) (proto.Message, error), message func(H, context.Context, M) error) func(*proc.Process[M]) error {
	switch {
	case call == nil:
		panic(fmt.Sprintf("actor: Serve of %T: call is nil", h))
	case message == nil:
		panic(fmt.Sprintf("actor: Serve of %T: message is nil", h))
	}
	s := served[M, H]{h, call, message}
	return loop(h, s, s)
}

// served hands a Serve's calls and messages to its functions.
type served[M proto.Message, H any] struct {
	h       H
	call    func(H, context.Context, M) (proto.Message, error)
	message func(H, context.Context, M) error
}

func (s served[M, H]) HandleCall(ctx context.Context, req M) (proto.Message, error) {
	return s.call(s.h, ctx, req)
}

func (s served[M, H]) HandleMessage(ctx context.Context, msg M) error {
	return s.message(s.h, ctx, msg)
}

// loop is the handler loop: calls go to calls, nil for none, the other
// messages to messages, and h's optional interfaces but CallHandler are
// found on h.
func loop[M proto.Message](h any, calls CallHandler[M], messages Handler[M]) func(*proc.Process[M]) error {
	downs, _ := h.(DownHandler)
	exits, _ := h.(ExitedHandler)
	init, _ := h.(Initializer)
	term, _ := h.(Terminator)
	mistyped(h, "Init", init != nil, "Init(ctx context.Context) error")
	mistyped(h, "Terminate", term != nil, "Terminate(ctx context.Context, err error)")
	mistyped(h, "HandleDown", downs != nil, "HandleDown(ctx context.Context, d proc.Down) error")
	mistyped(h, "HandleExited", exits != nil, "HandleExited(ctx context.Context, e proc.Exited) error")
	return func(p *proc.Process[M]) (err error) {
		if init != nil {
			if err := init.Init(p.Context()); err != nil {
				return err
			}
		}
		if term != nil {
			err = errGoexit // what a handler that calls runtime.Goexit leaves
			defer func() {
				ctx := context.WithoutCancel(p.Context())
				if r := recover(); r != nil {
					term.Terminate(ctx, fmt.Errorf("panic: %v", r))
					panic(r)
				}
				if errors.Is(err, errGoexit) {
					// An exit asked for first is the reason, as it is the process's.
					if ee, ok := errors.AsType[*proc.ExitError](context.Cause(p.Context())); ok {
						err = ee
					}
				}
				term.Terminate(ctx, err)
			}()
		}
		for {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			switch {
			case m.Down != nil:
				if downs != nil {
					err = downs.HandleDown(p.Context(), *m.Down)
				}
			case m.Exited != nil:
				if parent := p.Parent(); !parent.IsZero() && m.Exited.PID == parent {
					return &proc.ExitError{Reason: m.Exited.Reason}
				}
				if exits != nil {
					err = exits.HandleExited(p.Context(), *m.Exited)
				}
			case m.IsCall():
				err = call(p, calls, m)
			default:
				err = message(p, messages, m)
			}
			if errors.Is(err, ErrStop) {
				return nil
			}
			if err != nil {
				return err
			}
		}
	}
}

// mistyped panics if h has a method name taking a *proc.Process first but
// does not implement the interface that names it, ok, whose method is
// want: the loop would never call it. A method of that name taking
// anything else is h's own, an embedded list.List's Init say.
func mistyped(h any, name string, ok bool, want string) {
	t := reflect.TypeOf(h)
	if t == nil {
		panic("actor: the handler is nil")
	}
	m, has := t.MethodByName(name)
	if !has || ok || m.Type.NumIn() < 2 || !isProcess(m.Type.In(1)) {
		return
	}
	panic(fmt.Sprintf("actor: %T has a method %s, which the loop does not call: it is %s", h, name, want))
}

// isProcess reports whether t is a *proc.Process of any M.
func isProcess(t reflect.Type) bool {
	return t.Kind() == reflect.Pointer && t.Elem().PkgPath() == "braid.services/proc" && strings.HasPrefix(t.Elem().Name(), "Process[")
}

// message hands m to messages with its context.
func message[M proto.Message](p *proc.Process[M], messages Handler[M], m proc.Msg[M]) error {
	ctx, cancel := m.Context(p.Context())
	defer cancel()
	return messages.HandleMessage(ctx, m.Body)
}

// call hands the call m to calls with its context, which Later and
// Workers.ReplyLater find it in, and which ends as calls returns, and
// answers it with what calls returns.
func call[M proto.Message](p *proc.Process[M], calls CallHandler[M], m proc.Msg[M]) error {
	if calls == nil {
		_ = m.Reply(nil, fmt.Errorf("actor: %s does not handle calls", reflect.TypeFor[M]()))
		return nil
	}
	mctx, stop := m.Context(p.Context())
	defer stop()
	ctx, cancel := context.WithCancel(mctx)
	defer cancel()
	resp, err := calls.HandleCall(&callContext[M]{ctx, m}, m.Body)
	switch {
	case errors.Is(err, ErrNoReply):
		return nil
	case errors.Is(err, ErrStop):
		_ = m.Reply(resp, nil)
		return ErrStop
	}
	_ = m.Reply(resp, err)
	return nil
}

// callContext is a call's context: its Msg.Context, holding the call.
type callContext[M proto.Message] struct {
	context.Context
	m proc.Msg[M]
}

type callKey struct{}

func (c *callContext[M]) Value(key any) any {
	if _, ok := key.(callKey); ok {
		return c
	}
	return c.Context.Value(key)
}

func (c *callContext[M]) reply(resp proto.Message, err error) error { return c.m.Reply(resp, err) }

func (c *callContext[M]) context(parent context.Context) (context.Context, context.CancelFunc) {
	return c.m.Context(parent)
}

// heldCall is the call a handler's context holds: a callContext of any M.
type heldCall interface {
	reply(resp proto.Message, err error) error
	context(parent context.Context) (context.Context, context.CancelFunc)
}

// callOf returns the call ctx holds, nil for a context of no call.
func callOf(ctx context.Context) heldCall {
	c, _ := ctx.Value(callKey{}).(heldCall)
	return c
}

// Pending is a call to answer later: HandleCall keeps the one Later
// returns, and returns ErrNoReply.
//
//	func (g *Gate) HandleCall(ctx context.Context, req *gatepb.Wait) (proto.Message, error) {
//		g.waiting = append(g.waiting, actor.Later(ctx)) // answered when the gate opens
//		return nil, actor.ErrNoReply
//	}
//
// It is a value, which any goroutine may keep and answer. If the actor
// exits first, an unanswered caller gets proc.ErrNoProc.
type Pending struct{ c heldCall }

// Later returns the call ctx is the context of, a HandleCall's, to answer
// later with Pending.Reply.
func Later(ctx context.Context) Pending { return Pending{callOf(ctx)} }

// Reply answers the call with resp, or err, as HandleCall's result would:
// once, from any goroutine; a later Reply is dropped. It is proc.ErrNotCall
// for a Pending of no call: Later of a context that is not a HandleCall's.
func (p Pending) Reply(resp proto.Message, err error) error {
	if p.c == nil {
		return proc.ErrNotCall
	}
	return p.c.reply(resp, err)
}

// Context returns the call's context over parent, as HandleCall's was
// over the actor's: its sender, its metadata and its caller's deadline,
// for the work that answers it later. parent is what else ends that work:
// the actor's Context, say. For a Pending of no call, parent itself.
func (p Pending) Context(parent context.Context) (context.Context, context.CancelFunc) {
	if p.c == nil {
		return parent, func() {}
	}
	return p.c.context(parent)
}
