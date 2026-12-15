<p align="center"><img src="https://raw.githubusercontent.com/braid-services/.github/main/braid.svg" alt="" width="100%"></p>

# actor

[![CI](https://github.com/braid-services/actor/actions/workflows/ci.yml/badge.svg)](https://github.com/braid-services/actor/actions/workflows/ci.yml)
[![Coverage: 100%](https://img.shields.io/badge/coverage-100%25-brightgreen)](https://github.com/braid-services/actor/actions/workflows/ci.yml)

Actors and supervisors for [braid.services/proc](https://github.com/braid-services/proc):
a handler loop in the style of `gen_server`, supervisors that start
children and restart what fails, and workers that answer calls while the
actor goes on. Each is a proc process, which others monitor and link to as
they would any other, from this node or another.

```sh
go get braid.services/actor
```

Go 1.27.1 or later, as for proc.

**Pre-1.0.** Until 1.0 a minor release may change the API and the wire;
[CHANGES.md](CHANGES.md) says what changed and how to move, from
floatdrop/grpcproc v0.17.0's `actor` package included.

## Example

An actor that adds up what it is sent, under a supervisor that restarts it
if it fails:

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"log"

	"braid.services/actor"
	"braid.services/proc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// Tally adds up the numbers sent to it, answers a call with the total, and
// fails on a negative number.
type Tally struct{ total int64 }

func (t *Tally) HandleMessage(_ context.Context, n *wrapperspb.Int64Value) error {
	if n.GetValue() < 0 {
		return errors.New("a negative number")
	}
	t.total += n.GetValue()
	return nil
}

func (t *Tally) HandleCall(context.Context, *wrapperspb.Int64Value) (proto.Message, error) {
	return wrapperspb.Int64(t.total), nil
}

func main() {
	if err := run(context.Background()); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	node, err := proc.NewNode(proc.Config{Name: "a"})
	if err != nil {
		return err
	}
	defer node.Stop(ctx)

	_, err = actor.Supervise(node, actor.Spec{Children: []actor.ChildSpec{
		actor.Child("tally", func() *Tally { return &Tally{} }),
	}})
	if err != nil {
		return err
	}

	tally := proc.Named[*wrapperspb.Int64Value]("a", "tally")
	_ = tally.Send(ctx, node, wrapperspb.Int64(2))
	_ = tally.Send(ctx, node, wrapperspb.Int64(3))
	total, err := tally.Call[*wrapperspb.Int64Value](ctx, node, wrapperspb.Int64(0))
	if err != nil {
		return err
	}
	fmt.Println(total.GetValue())
	return nil
}
```

It prints `5`: one sender's messages arrive in order, so the call comes
after both sends. Sent a negative number, the tally fails, and the
supervisor starts it again under its name from a fresh `Tally`, at 0.

## What is in it

- `Run` turns a `Handler`, a struct whose methods take a context and a
  message as a gRPC server's do, into a process function. `HandleCall`,
  `HandleDown`, `HandleExited`, `Init` and `Terminate` are optional. The
  context carries the message's metadata and the caller's deadline, and
  `proc.Self` and `proc.Sender` of it are the actor and the sender;
  `Later` keeps a call to answer when the actor is ready. `Serve` runs the handler of a contract
  [protoc-gen-braid](https://github.com/braid-services/protoc-gen-braid)
  writes from a protobuf service, with the dispatch it writes.
- `Supervise` starts a supervisor and its children, in order:
  one-for-one, one-for-all or rest-for-one; permanent, transient or
  temporary children; a bound on restarts, past which it fails and its own
  supervisor takes over. A restart waits for a named child, a child
  supervisor or a `ChildInstance` to exit before starting it again.
  `ChildInstance` keeps state private to one child across restarts.
- `StartChild`, `StopChild` and `Children` change and read a running
  supervisor, `StartChild` from the supervisor's node, as a spec holds Go
  functions; `StartChildFrom` asks one on any node for a child its factory
  builds from a message.
- `Workers.ReplyLater(ctx, fn)` answers the call `ctx` is handling from a
  process of its own, at most n at once, while the actor goes on.

## Documentation

- The guide on braid.services: [handlers](https://braid.services/docs/actors),
  [supervisors](https://braid.services/docs/supervisors) and
  [workers](https://braid.services/docs/workers).
- [pkg.go.dev/braid.services/actor](https://pkg.go.dev/braid.services/actor):
  the API, each identifier with its contract, and runnable examples.
- [docs/DESIGN.md](docs/DESIGN.md): why each part is as it is, and what was
  left out.
- [docs/INVARIANTS.md](docs/INVARIANTS.md): every promise, where the code
  keeps it, and the tests that fail when it breaks.
- [CHANGES.md](CHANGES.md): what changed, release by release.
- [RELEASING.md](RELEASING.md): how a release is made.

## License

MIT: see [LICENSE](LICENSE).
