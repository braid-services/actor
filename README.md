# actor

Actors and supervisors for [braid.services/proc](https://github.com/braid-services/proc):
a handler loop in the style of `gen_server`, supervisors that restart what
fails, and workers that answer calls while the actor goes on.

It is moving here from
[floatdrop/grpcproc](https://github.com/floatdrop/grpcproc) v0.17.0's
`actor` package, onto proc's API. Nothing here is usable yet;
[PLAN.md](PLAN.md) says what comes and in what order.
