# Contributing to mainframeconv

## Sign-off

Every commit needs a Developer Certificate of Origin 1.1 sign-off. Read
<https://developercertificate.org/>, then commit with `git commit -s` so the
`Signed-off-by:` trailer is there. A commit without one cannot be merged —
not as a formality, but because it is the only record that the person who
wrote the code had the right to contribute it.

## Before you open a pull request

Run the gate:

```
ci/check.sh
```

`ci/check.sh` needs network access to the Go module proxy (the modules
`go.mod` pins, and the toolchain it names if the local Go is older); for an
air-gapped run, fill the module cache first and run it with `GOPROXY=off`.

It is the same one CI runs, and it prints what it does *not* cover at the end.
Read that list: a change inside it needs a test that a reviewer can point at.

## What a good change looks like here

This tool decodes data that came off a mainframe and writes it somewhere
durable. Two kinds of defect matter more than the rest: producing a wrong
value without saying so, and reading past the end of a buffer a copybook
described badly. Changes near either want a fixture, not an assertion about
behaviour in the abstract.

- **One thing per pull request.** A fix and a refactor in the same diff means
  the fix cannot be reverted without the refactor.
- **A test that fails without the change.** If you cannot write one, say so in
  the description and explain why; that is a conversation, not a refusal.
- **Say why in the commit message, not what.** The diff already says what.

## Reporting a vulnerability

Privately, to `security@xogtatech.com`. Please do not open a public issue for
anything exploitable — see SECURITY.md.

## Licence

Contributions are accepted under the Apache License 2.0, the licence this
project is released under. You keep the copyright in what you wrote.
