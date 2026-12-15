package actor

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"sync"

	"google.golang.org/protobuf/proto"

	"braid.services/proc"
)

// ErrWorkersBusy answers a call ReplyLater has no free worker for. It was
// never handled, so making the call again cannot run it twice.
var ErrWorkersBusy = errors.New("actor: every worker is busy; try again")

// Workers answers an actor's calls on processes of their own, at most n at
// once, so a slow answer does not hold up the actor or the messages behind
// it. Each answer is a process: cheap, but with the hooks and events of one.
// An actor makes its own, in Init or in its factory, and uses it from
// HandleCall:
//
//	type Inventory struct {
//		left    map[string]int64
//		reports *actor.Workers // actor.NewWorkers(4).Label("report")
//	}
//
//	func (i *Inventory) HandleCall(ctx context.Context, req *pb.Stock) (proto.Message, error) {
//		switch op := req.Op.(type) {
//		case *pb.Stock_Report:
//			left := maps.Clone(i.left) // the state as this call found it
//			return nil, i.reports.ReplyLater(ctx, func(ctx context.Context) (*pb.Report, error) {
//				return render(ctx, left, op.Report)
//			})
//		…
//	}
type Workers struct {
	slots chan struct{}
	label string
}

// NewWorkers returns Workers that run at most n answers at once, each a
// process labelled "reply" (see Label). It panics for n < 1.
func NewWorkers(n int) *Workers {
	if n < 1 {
		panic(fmt.Sprintf("actor: NewWorkers(%d): n must be at least 1", n))
	}
	return &Workers{slots: make(chan struct{}, n), label: "reply"}
}

// Label returns Workers whose processes are labelled label ("" is "reply"),
// the key Node.Processes, profiles and metrics tell them apart by; w is
// unchanged. The two share their n places: the bound counts every label. A
// label is a metrics key, so it comes from a small set, a tool's name, say,
// never from what a caller sends.
func (w *Workers) Label(label string) *Workers {
	w.made()
	return &Workers{slots: w.slots, label: cmp.Or(label, "reply")}
}

// made panics for Workers not made by NewWorkers, nil included.
func (w *Workers) made() {
	if w == nil || w.slots == nil {
		panic("actor: Workers not made by NewWorkers")
	}
}

// ReplyLater answers the call ctx is the context of, a HandleCall's, with
// what fn returns, as HandleCall's response and error would be, from a
// worker process the actor spawns, linked to it. fn's ctx is the call's
// context over the worker's: it carries the call's metadata and deadline,
// ends when the actor does, and proc.Self of it is the worker, to send and
// call from; a caller that cancels with no deadline is not seen. A goroutine
// cannot be killed: a fn that does not watch ctx runs on after the actor,
// holding its place. The actor carries on at once, so fn must not touch the
// actor's state, only what nothing changes: a copy, or a value replaced,
// never modified.
//
// HandleCall returns what ReplyLater returns, which answers the call unless
// it is ErrNoReply:
//   - ErrNoReply once a worker has the call;
//   - ErrWorkersBusy, without running fn, while n workers are answering;
//   - the error spawning the worker.
//
// For a context that is not a HandleCall's, ReplyLater returns
// proc.ErrNotCall, which ends an actor whose HandleMessage returns it. A
// worker's place is free before its answer is sent, so a caller that has
// the answer finds it free. A panic in fn answers the call with
// "panic: …", then ends the worker as panics do; the actor carries on. ReplyLater panics for Workers not made by
// NewWorkers.
func (w *Workers) ReplyLater[R proto.Message](ctx context.Context, fn func(ctx context.Context) (R, error)) error {
	w.made()
	c := callOf(ctx)
	if c == nil {
		return proc.ErrNotCall
	}
	select {
	case w.slots <- struct{}{}:
	default:
		return ErrWorkersBusy
	}
	// proc can start the worker even if a spawn hook panics. Only a
	// successful Spawn hands it the place and the work.
	ready := make(chan bool, 1)
	spawned := false
	defer func() {
		if !spawned {
			<-w.slots
		}
		ready <- spawned
	}()
	_, err := proc.Self(ctx).Spawn(func(wp *proc.Process[proto.Message]) error {
		if !<-ready {
			return nil
		}
		free := sync.OnceFunc(func() { <-w.slots })
		answer := func(resp proto.Message, err error) {
			free()
			_ = c.reply(resp, err) // a call is answered once: a later Reply is dropped
		}
		defer func() {
			if r := recover(); r != nil {
				answer(nil, fmt.Errorf("panic: %v", r))
				panic(r)
			}
			answer(nil, errNoAnswer) // after runtime.Goexit; nothing once fn has answered
		}()
		ctx, cancel := c.context(wp.Context())
		defer cancel()
		answer(fn(ctx))
		return nil
	}, proc.WithLabel(w.label), proc.LinkParent())
	if err != nil {
		return err
	}
	spawned = true
	return ErrNoReply
}

var errNoAnswer = errors.New("actor: the worker ended without answering")
