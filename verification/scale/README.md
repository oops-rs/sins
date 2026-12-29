# Cost as a store grows

This measures one server on SQLite: how its cost grows with committees, events,
past chair appointments, open streams, concurrent callers and agents. It uses synthetic identities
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
| `--streams A,B` | 0,1,10,50 | Open named streams of `ios`, each read as fast as it speaks. |
| `--callers A,B` | 1,10,50 | Callers that append to `ios` at once. Each is measured with each number of streams. |
| `--roster A,B` | 10,200,1000 | Agents in the roster beyond the five that work, each on its own empty store. |
| `--chain true` | false | Turn the command chain on. |
| `--store FILE` | | Seed this file if it is missing, else measure it again. It is never changed after that. |

The first calls are made on `ios`, one at a time:

- **note**, and a **request to another committee**, from the chair of `ios` to
  the chair of `web`;
- **permit** (`ReadDelegation`), **chair** (`GetChair`), **task board**
  (`ReadThreads` with no filter, which returns every task thread),
  **docket** (`ReadDocket` of the chair) and **what waits** (`ReadPending`);
- **me** and **directory** over every committee, **directory of a committee**,
  and the **replay of web**, its whole log to one new stream.

The first docket folds the whole log of `ios`, and with 20 calls it is the 95th
percentile, as is the first directory. The median is what a running server pays.

The rows of streams and callers each append 500 notes to `ios`. They give the
time of one append, and the notes per second that had reached every stream. The
rosters repeat a note, a docket and the row with the most streams.

## Comparing two revisions

Check out the older revision elsewhere, copy this directory into its
`verification`, and give both the same `--store`. Alternate the two, with
nothing else running, and compare several runs of each. Give the spread with the
median: with other builds on the machine, one run can take three times another.

```sh
cargo run --release --locked -- --committees 2 --store /path/to/two.db
```
