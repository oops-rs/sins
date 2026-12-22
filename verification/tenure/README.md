# The older authorizations across releases

`older.py` checks logs that hold what appointments replaced: a tenure-bound, a
default and a revoked personal grant, a person's approval with a child budget,
an execution proxy and what it approved, and an intelligent task grant. SINS
0.5.0, the last release to issue them, writes two such logs. In one the Chair
never left, in the other it left and returned.

```sh
python3 verification/tenure/older.py /path/to/new-directory
```

It needs Python 3.11+ and the published packages in Cargo's cache
(`verification/compat/run.py --fetch` gets them), and uses only temporary SQLite
files and synthetic identities. The new directory keeps the builds, the logs and
`observed.json`.

Every published release and this checkout open a copy each, then this checkout
opens what they left. Last, 0.5.0 opens a log this checkout has used, and the
unused slots, the budget and the proxy must work there.

- 0.1.0, 0.2.0 and 0.3.0 give no permit and allocate no child for a personal
  request. They read the whole history and can append to it. Their triage
  suspends a personal request without a child, which ends its permit.
- They do not retire personal grants. A session dismissed and appointed again
  there finds its unexpired grants usable after an upgrade. 0.4.0 and later
  retire them at the dismissal.
- 0.4.0 answers 500 for a tenure-bound grant and never takes it for a default one.
- A Chair change made by any release ends all of it for this version.

## The fixture of `tests/issued.rs`

`tests/issued/0.5.0.sql` is `stores/same.db` as text, and `0.5.0.json` its entry
in `stores/grants.json`. The dump leaves out two values, which are added at its
end:

```sh
sqlite3 same.db .dump
sqlite3 same.db "PRAGMA application_id" "PRAGMA user_version"
```
