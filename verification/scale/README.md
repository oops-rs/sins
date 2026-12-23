# Cost as a store grows

This measures one server on SQLite with one caller: how its cost grows with
committees, events and past chair appointments. It uses synthetic identities
and temporary stores, starts no listener and is not part of CI.

```sh
cargo run --release --locked
```

Run it from this directory. It seeds a store in a separate process, opens a
copy, waits for the first watchdog pass, then prints startup, resident memory
and the median and 95th percentile of each call. The default takes less than a
minute with a warm build. It needs `ps`, so it does not run on Windows.

| Option | Default | |
| --- | --- | --- |
| `--committees N` | 100 | All hold events. `ios` and `web` also have seated agents and chairs. |
| `--events M` | 100000 | Split evenly over the committees, as a request, its answer and its archived status. |
| `--appointments K` | 20 | Past chairs of `ios`. |
| `--settle SECONDS` | 5 | Wait after startup. Give a store with a million events 20 or more. |
| `--store FILE` | | Seed this file if it is missing, else measure it again. It is never changed after that. |

The calls are made on `ios`, one at a time:

- **note**, and a **request to another committee**, from the chair of `ios` to
  the chair of `web`;
- **permit** (`ReadDelegation`), **chair** (`GetChair`), **task board**
  (`ReadThreads` with no filter, which returns every task thread) and
  **docket** (`ReadDocket` of the chair).

The first docket folds the whole log of `ios`, and with 20 calls it is the 95th
percentile. The median is what a running server pays.

## Comparing two revisions

Check out the older revision elsewhere, copy this directory into its
`verification`, and give both the same `--store`. Alternate the two, with
nothing else running, and compare several runs of each.

```sh
cargo run --release --locked -- --committees 2 --store /path/to/two.db
```
