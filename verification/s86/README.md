# S8.6 ablation consumer

An independent host built only on the published `host` API. It compares four
variants: O (v0.4.0), A (grant listing), B (chair tenure) and AB (combined
candidate). All identities are synthetic and all stores are temporary.

```sh
python3 -I verification/s86/run.py --out DIR --steps prepare test replay package
python3 -I verification/s86/run.py --out DIR --steps bench report
python3 -I verification/s86/paired.py DIR
```

`paired.py` repeats only the personal SQLite cells, over more rounds, to separate
small differences from noise.

`DIR` must be outside the checkout. The runner exports each variant with
`git archive`, packages it, copies this crate into the unpacked archive and
builds there with a separate target directory. It reads branches and never
changes them. `--variants O AB --ref AB=COMMIT` limits a run to one pinned candidate. A variant whose library equals O is recorded as "no change yet"
and not measured. Dependencies must already be in the Cargo cache.

|Path|Purpose|
|---|---|
|`tests/matrix.rs`|0.4.0 behavior, on memory and SQLite. Identical for every variant|
|`tests/service.rs`|Service Speaker and bounded Chair delegation|
|`tests/chair_recovery.rs`|A chair change that commits but loses its reply. Must fail on O and A and pass on B and AB|
|`tests/query.rs`|`list_grants`. Built only for variants that have it|
|`tests/tenure.rs`|`issue_tenure_grant`, next to default grants. Built only for variants that have it|
|`src/bin/replay.rs`|One SQLite log opened in turn by different variants, including going back to O. The `bound` chains carry tenure-bound grants through O|
|`src/bin/bench.rs`|Latency, CPU and storage calls for one mode and store per process|
|`src/probe.rs`|A `LogStore` wrapper that counts calls and pauses or fails one chosen write|

## Reading the benchmark

- `ordinary` is a request from another person's agent, Alice's approval, one
  delegated child and its permit. `personal` replaces the first two steps with
  one `dispatch` and adds a root permit read. The two modes reach the same
  state by different steps, so compare whole iterations or matching steps.
- `tenure` is `personal` with a tenure-bound grant. `list` reads one held grant.
- Timed runs use the plain store. Calls are counted in separate processes
  through the wrapper. A call is one `LogStore` method, not one SQL statement.
- O2 is the O binary under another name. A difference between O and another
  variant means nothing unless it is clearly larger than O against O2.
- Compare variants with the paired table. Other work on the host slows every
  variant in a round alike, which the absolute numbers cannot separate.
- CPU covers the timed loop of the whole process. Peak RSS covers the whole
  process, including startup and the growing in-memory log.
- Run `bench` alone. The report states the load before each process.

The wrapper takes the SQLite engine lease itself. An engine that received the
lease would replace the wrapper with the inner store and nothing would be counted.

`verification/standalone` enables `embedded`, so its graph includes SQLite. The
runner compares that graph and also the crate's own `memory`-only graph, which
must not contain `rusqlite`.
