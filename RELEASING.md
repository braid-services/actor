# Releasing

One module, `braid.services/actor`, released by a tag on main and its notes
in [CHANGES.md](CHANGES.md), as proc is. No script: each step below is one
command or one check.

Before 1.0, a release that breaks the API or the wire is a minor one
(v0.N.0), and its notes say how to move; one that breaks neither is a
patch (v0.N.M).

## Before the tag

1. **The notes.** CHANGES.md's section for the release, its heading the
   version and the date, says what broke and how to move, what was added,
   and what was fixed. A change to `braid.actor.v1` says whether nodes of
   the last release and this one can call each other's supervisors. Pushed
   to main first, so that the checks below run on the commit to tag.
2. **proc is a release.** `go.mod` requires a tagged proc, not a commit of
   its main, and `third_party/braid/proc/v1/proc.proto` is that release's,
   which CI checks.
3. **The slow checks** pass on the commit to tag, as CI does: the stress
   run (`gh workflow run nightly.yml --ref main`) and both mutation passes
   (`gh workflow run mutation.yml --ref main`), with no survivor
   unexplained.
4. **The import path is served.** From a clean module outside the
   repository, `GOPROXY=direct go list -m braid.services/actor@main`
   resolves, and `curl -fsS 'https://braid.services/actor?go-get=1'`
   answers with `<meta name="go-import" content="braid.services/actor git
   https://github.com/braid-services/actor">`.

## The tag

The commit tagged is the one the checks ran on, which each run's page
names; it is main's head, or a change landed meanwhile and the checks it
touches run again.

```sh
git fetch origin
git tag -a vX.Y.Z -m vX.Y.Z <commit>
git push origin vX.Y.Z
```

Never tag a version not meant to exist: the module proxy keeps every
version it has fetched, and deleting or moving the tag changes nothing
there. A release that was a mistake is retracted by the next one, with a
`retract` directive in `go.mod`.

## After the tag

- The GitHub release, with the notes:
  `gh release create vX.Y.Z --verify-tag --title vX.Y.Z --notes-file notes.md`
  (`--verify-tag`, or a tag missing from origin is made from main), the
  file holding CHANGES.md's section with its links made absolute
  (`https://github.com/braid-services/actor/blob/vX.Y.Z/docs/DESIGN.md`):
  a release page resolves a relative one under `/releases`.
- The proxy fetches it, after which pkg.go.dev lists it:
  `GOPROXY=https://proxy.golang.org go list -m braid.services/actor@vX.Y.Z`.
- Each module of the organization that requires actor moves to the
  release with `go get braid.services/actor@vX.Y.Z`; from the
  organization's checkout, `find . -name go.mod -not -path
  '*/node_modules/*' -exec grep -l 'braid\.services/actor v' {} +` lists
  them, the site's docs module included.
- The site, braid-services/site, gives the release: `src/modules.ts`'s
  `release` for actor names the version, in place of its `prerelease` at
  the first one, and its pages that say which version is out say so, as
  do the READMEs of the modules above. Pushing its main publishes
  braid.services.
