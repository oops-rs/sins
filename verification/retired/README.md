# What 0.10 removed, in an older log

`tests/retired.rs` opens logs of earlier releases and compares the task board with
the one that 0.9.1 shows for them, the last release before the removal.

- `0.9.1.sql`, written by 0.9.1, holds batch plans, seat grants and a message of a
  configured trigger: requests that were released, refused, approved by a person,
  answered or left open, and two that the release had not judged when it stopped.
- `0.5.0.sql`, written by 0.5.0, holds what appointments replaced: three personal
  grants, one of them bound to the chair's term and one revoked, a person's
  approval with a budget for child requests, an execution proxy, and a request
  that each of them let start. `verification/tenure/older.py` of the tag `v0.9.1`
  made it, and its notes name the events.

`write.rs` writes the first log, and notes the board of both and the commands of
the first. To write it again:

```sh
bash verification/retired/write.sh /path/to/new-directory
```

It needs the published 0.9.1 and its dependencies in Cargo's cache, and uses only
temporary SQLite files and synthetic identities. Copy `0.9.1.sql`, `0.9.1.json`
and `0.5.0.json` to `tests/retired/`.

## Going back and forth

`run.py` opens both logs with each of the 14 published releases and with this
checkout, in turn:

```sh
python3 verification/retired/run.py /path/to/new-directory --fetch
```

It needs Python 3.11 or later. `--fetch` downloads the published releases; without
it nothing is downloaded. `--only 0.5.0 0.9.1` takes these releases only. All of
them take about two minutes. The directory holds the builds, the copies of the
logs and `observed.json`.

For each release it checks:

- This checkout shows the board of 0.9.1 and gives no permit.
- After one of the two has worked in the log, the other shows every thread that
  was not touched as before, and gives a permit for the same requests.
- What the release wrote itself reads the same here.
- A session dismissed here, or a chair replaced here, ends there what it ends when
  the release does it itself.

For 0.5.0, which issued the older authorizations, it also uses what is left of
them after this checkout had the log. A verdict that a server adds when it starts
has another number and time in every copy, so these are left out.
