// Package actor is optional structure on top of proc processes: a handler
// loop in the style of gen_server, supervisors that start children and
// restart what fails, and workers that answer calls while the actor goes
// on. It uses only proc's public API, so it can be ignored or replaced.
//
// An actor is a plain struct holding its dependencies, built by a
// constructor, so it fits a DI container:
//
//	type Orders struct{ repo *Repo }
//
//	func (o *Orders) HandleMessage(p *proc.Process[*orderspb.Order], m proc.Msg[*orderspb.Order]) error { … }
//	func (o *Orders) HandleCall(p *proc.Process[*orderspb.Order], m proc.Msg[*orderspb.Order]) (proto.Message, error) { … }
//
//	addr, err := node.Spawn(actor.Run(&Orders{repo: repo}), proc.WithName("orders"))
package actor

import (
	"context"
	"errors"
	"fmt"
	"reflect"

	"google.golang.org/protobuf/proto"

	"braid.services/proc"
)

// Handler handles the messages sent to an actor whose mailbox holds M.
// Returning an error ends the actor with that error as its exit reason;
// ErrStop ends it normally.
type Handler[M proto.Message] interface {
	HandleMessage(p *proc.Process[M], m proc.Msg[M]) error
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
//	func (pr *Pricer) HandleCall(p *proc.Process[*pricespb.Quote], m proc.Msg[*pricespb.Quote]) (proto.Message, error) { … }
//
//	addr, err := node.Spawn(actor.Run(&Pricer{table: table}))
//
// Run panics for an actor that embeds CallsOnly but has no HandleCall, which
// is what spawning Pricer{} rather than &Pricer{} gives.
type CallsOnly[M proto.Message] struct{}

// HandleMessage logs m and drops it.
func (CallsOnly[M]) HandleMessage(p *proc.Process[M], m proc.Msg[M]) error {
	p.Log().Warn("actor: dropped a message sent without a call", "from", m.From, "type", proto.MessageName(m.Body))
	return nil
}

func (CallsOnly[M]) callsOnly() {}

// CallHandler answers calls: the returned message, or error, is the reply,
// and the actor carries on. Return ErrNoReply to answer later with
// m.Reply(…), from any goroutine; ErrStop to reply and then stop.
//
// Without it, a call is answered with an error.
type CallHandler[M proto.Message] interface {
	HandleCall(p *proc.Process[M], m proc.Msg[M]) (proto.Message, error)
}

// DownHandler is told when a process the actor monitors exits. Without it,
// Downs are ignored.
type DownHandler[M proto.Message] interface {
	HandleDown(p *proc.Process[M], d proc.Down) error
}

// ExitedHandler is told when a process the actor is linked to exits, if the
// actor traps exits (p.SetTrapExit(true), in Init, say). Without it, those
// Exiteds are ignored. One from the actor's parent ends the actor all the
// same, with the parent's reason, as it ends a gen_server: an actor spawned
// with proc.LinkParent ends with its parent once it takes the parent's
// Exited, after the messages queued before it.
type ExitedHandler[M proto.Message] interface {
	HandleExited(p *proc.Process[M], e proc.Exited) error
}

// Initializer runs before the first message. An error ends the actor
// before it handles anything, and Terminate is not called.
type Initializer[M proto.Message] interface {
	Init(p *proc.Process[M]) error
}

// Terminator runs when the actor ends, however it ends: err is nil after
// ErrStop, the handler's error, an *proc.ExitError after Exit or the exit
// of a process it is linked to, context.Canceled when the node stops,
// "panic: …" (after which the panic continues, and proc reports it), or
// "goexit" when a handler called runtime.Goexit.
type Terminator[M proto.Message] interface {
	Terminate(p *proc.Process[M], err error)
}

var (
	// ErrStop, returned from a handler, ends the actor normally. From
	// HandleCall, the reply is sent first.
	ErrStop = errors.New("actor: stop")
	// ErrNoReply, returned from HandleCall, means the actor will answer
	// later with m.Reply(…).
	ErrNoReply = errors.New("actor: reply later")

	errGoexit = errors.New(proc.ReasonGoexit)
)

// Run turns a Handler into a process function, for Node.Spawn,
// Process.Spawn or Process.SpawnMonitor.
func Run[M proto.Message](h Handler[M]) func(*proc.Process[M]) error {
	calls, _ := h.(CallHandler[M])
	if _, ok := h.(interface{ callsOnly() }); ok && calls == nil {
		panic(fmt.Sprintf("actor: %T embeds CallsOnly but has no HandleCall; with a pointer receiver, pass a pointer", h))
	}
	return loop(h, calls, h)
}

// Serve turns h into a process function as Run does, but hands its calls
// to call and the messages sent to it without one to message: the
// dispatch protoc-gen-braid writes for a contract, whose handler interface
// h implements, and which its Run<S> hands here. Serve panics for a nil
// call or message: a nil call is not taken for an actor without calls. h's
// Init, Terminate, HandleDown and HandleExited, if it has them, run as
// under Run; its own HandleCall and HandleMessage, if it has them, do not.
func Serve[M proto.Message, H any](h H, call func(H, *proc.Process[M], proc.Msg[M]) (proto.Message, error), message func(H, *proc.Process[M], proc.Msg[M]) error) func(*proc.Process[M]) error {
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
	call    func(H, *proc.Process[M], proc.Msg[M]) (proto.Message, error)
	message func(H, *proc.Process[M], proc.Msg[M]) error
}

func (s served[M, H]) HandleCall(p *proc.Process[M], m proc.Msg[M]) (proto.Message, error) {
	return s.call(s.h, p, m)
}

func (s served[M, H]) HandleMessage(p *proc.Process[M], m proc.Msg[M]) error {
	return s.message(s.h, p, m)
}

// loop is the handler loop: calls go to calls, nil for none, the other
// messages to messages, and h's optional interfaces but CallHandler are
// found on h.
func loop[M proto.Message](h any, calls CallHandler[M], messages Handler[M]) func(*proc.Process[M]) error {
	downs, _ := h.(DownHandler[M])
	exits, _ := h.(ExitedHandler[M])
	init, _ := h.(Initializer[M])
	term, _ := h.(Terminator[M])
	return func(p *proc.Process[M]) (err error) {
		if init != nil {
			if err := init.Init(p); err != nil {
				return err
			}
		}
		if term != nil {
			err = errGoexit // what a handler that calls runtime.Goexit leaves
			defer func() {
				if r := recover(); r != nil {
					term.Terminate(p, fmt.Errorf("panic: %v", r))
					panic(r)
				}
				if errors.Is(err, errGoexit) {
					// An exit asked for first is the reason, as it is the process's.
					if ee, ok := errors.AsType[*proc.ExitError](context.Cause(p.Context())); ok {
						err = ee
					}
				}
				term.Terminate(p, err)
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
					err = downs.HandleDown(p, *m.Down)
				}
			case m.Exited != nil:
				if parent := p.Parent(); !parent.IsZero() && m.Exited.PID == parent {
					return &proc.ExitError{Reason: m.Exited.Reason}
				}
				if exits != nil {
					err = exits.HandleExited(p, *m.Exited)
				}
			case m.IsCall():
				err = call(p, calls, m)
			default:
				err = messages.HandleMessage(p, m)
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

func call[M proto.Message](p *proc.Process[M], calls CallHandler[M], m proc.Msg[M]) error {
	if calls == nil {
		_ = m.Reply(nil, fmt.Errorf("actor: %s does not handle calls", reflect.TypeFor[M]()))
		return nil
	}
	resp, err := calls.HandleCall(p, m)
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
