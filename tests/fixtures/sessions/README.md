# Session fixtures

`SYNTHETIC-two-sessions.canonical.jsonl` is hand-written in the `telos.session.v1` shape that
`telos-session import` emits. It is SYNTHETIC: the numbers are chosen to make the assertions in
`tests/sessions_it.rs` checkable by hand (a session spanning midnight, two models, a malformed line,
a foreign-schema line), not captured from a real session. Real-data runs are reported in the PR
description, and no real transcript is committed.
