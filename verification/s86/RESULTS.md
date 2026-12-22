# S8.6.4 results

2026-12-22. O = v0.4.0 (a823f36). The final candidate, AB, is 2df6db9, version 0.4.1.
A (grant listing, 1ac5f60) and B (chair tenure, 27677fc) come from an earlier run, whose
AB was afea730. `run.py` and `paired.py` produced the numbers.

## Findings

- The final AB passes the 0.4.0 matrix on memory and SQLite, the service checks, its
  own checks, packaging and every SQLite chain. Dependency graphs match O.
- O and A keep the old writer state when a chair change commits but its reply is
  lost. B and AB fix this. The fix changes no storage count measured here.
- B and the earlier AB could issue a tenure-bound grant after its caller had gone. The
  final AB issues nothing and leaves the ID free. An issue already writing completes.
- Default paths make the same storage calls in every variant. No latency, CPU or
  memory difference from O was shown.
- A tenure-bound grant adds one `epoch` call to each submit, delegate and permit. On
  SQLite the final AB showed a median of 8% more latency and 9% more CPU than with a
  default personal grant. The latency interval of that run alone includes no change. The
  three other comparisons, on B, afea730 and 10479db, gave 6-9% with intervals above zero.
- 0.4.0 refuses a tenure-bound grant and leaves it intact. After the upgrade, a grant
  still in its tenure works and one whose Chair changed meanwhile does not.

## Final run: O and AB at 2df6db9

|Group|O|AB|
|---|---|---|
|matrix memory|12/12|12/12|
|matrix sqlite|12/12|12/12|
|service|2/2|2/2|
|chair recovery|0/2, expected|2/2|
|query|no API|2/2|
|tenure, with abandoned issues|no API|16/16|
|check-package.sh|486 tests|487 tests|
|dependency graphs|baseline|same as O|

SQLite chains that passed: O > O > O, O > AB > O > AB, AB > O > AB and
bound > AB > O > AB. Each test program expected to pass then ran 20 more times without a
failure.

Personal SQLite paths, 40 rounds in random order, 160 processes. Values are the median
ratio within a round and a 95% bootstrap interval. Latency is the sum of the
per-operation p50s. O2 is the O binary again.

|Comparison|Latency|CPU|
|---|---|---|
|O2 / O, default grant (noise)|0.992 [0.938-1.012]|0.997 [0.903-1.047]|
|AB / O, default grant|0.995 [0.940-1.049]|1.000 [0.914-1.079]|
|AB, tenure-bound / default|1.081 [0.980-1.127]|1.086 [1.005-1.146]|

Load was 8.0-12.1. No `rustc` or `clippy-driver` was running before any of the 160
processes. A test program of another session was running right after the last one. Storage
calls per operation equal those of afea730 in the last storage table, for every mode and
store.

## Limits

- The host was never idle. Absolute latencies and p95 run high. Use the ratios. The
  final intervals do not exclude a latency change of about 6% or a CPU change of about 9%
  on default paths.
- The final run timed only the personal SQLite paths. Ordinary requests, the memory
  store and RSS were timed on the earlier AB. Later library changes touch only
  issuing, listing and how a tenure check reads the epoch.
- One machine and one toolchain. Linux and Windows were not run.
- Restarts here are clean stops. Power loss and killed processes were not tested.
- Calls are `LogStore` methods, not SQL statements. Each benchmark process uses one
  secretary with one grant, so listing with many grants was not measured.
- The consumer cannot prove which check refuses an issue racing a chair change. A
  mutant that drops the chair check inside the writer was caught only through the
  unappointed-Chair case. The kernel's own unit test covers the exact order.

Host: Apple M5 Ultra, 30 CPUs, macOS-27.2-arm64-arm-64bit-Mach-O. rustc 1.100.1 (20ddd0171 2026-11-25). Consumer built against each packaged crate.

## Earlier run: O, A, B and AB at afea730

Load was 11.6-23.4 in the main run. Its tables follow. Its tenure group had 12 checks,
before the abandoned-issue checks existed.

The paired table below gave B a latency ratio of 1.24 [0.97-1.32] on the personal SQLite
path. A longer run was added because of that cell, with 40 rounds, 240 processes and load
11.0-15.6:

|Comparison|Latency|CPU|
|---|---|---|
|O2 / O, default grant (noise)|0.977 [0.960-1.024]|0.971 [0.950-1.026]|
|B / O, default grant|0.986 [0.944-1.036]|0.983 [0.963-1.059]|
|AB / O, default grant|0.993 [0.924-1.053]|0.987 [0.945-1.052]|
|B, tenure-bound / default|1.057 [1.013-1.133]|1.081 [1.007-1.151]|
|AB, tenure-bound / default|1.068 [1.036-1.139]|1.075 [1.042-1.148]|

### Variants

|Variant|Commit|Status|Variant checks|
|---|---|---|---|
|A|1ac5f60|ready|query|
|AB|afea730|ready|query, tenure|
|B|27677fc|ready|tenure|
|O|a823f36|ready|none|

### Behavior

|Variant|Group|Passed|Failed|Expected|As expected|
|---|---|---|---|---|---|
|O|matrix memory|12|0|pass|yes|
|O|matrix sqlite|12|0|pass|yes|
|O|service|2|0|pass|yes|
|O|chair recovery|0|2|fail|yes|
|A|matrix memory|12|0|pass|yes|
|A|matrix sqlite|12|0|pass|yes|
|A|service|2|0|pass|yes|
|A|chair recovery|0|2|fail|yes|
|A|query|2|0|pass|yes|
|B|matrix memory|12|0|pass|yes|
|B|matrix sqlite|12|0|pass|yes|
|B|service|2|0|pass|yes|
|B|chair recovery|2|0|pass|yes|
|B|tenure|12|0|pass|yes|
|AB|matrix memory|12|0|pass|yes|
|AB|matrix sqlite|12|0|pass|yes|
|AB|service|2|0|pass|yes|
|AB|chair recovery|2|0|pass|yes|
|AB|query|2|0|pass|yes|
|AB|tenure|12|0|pass|yes|

### One SQLite log across versions

The first version writes. Each later one reopens and checks.

|Chain|Result|
|---|---|
|A > O > A|ok|
|AB > O > AB|ok|
|B > O > B|ok|
|O > A > O > A|ok|
|O > AB > O > AB|ok|
|O > B > O > B|ok|
|O > O > O|ok|
|bound > AB > O > AB|ok|
|bound > B > O > B|ok|

### Packaging

|Variant|check-package.sh|Tests passed|standalone graph|memory-only graph|
|---|---|---|---|---|
|A|ok|486|same as O|same as O|
|AB|ok|487|same as O|same as O|
|B|ok|486|same as O|same as O|
|O|ok|486|same as O|same as O|

### Benchmark

12 processes per cell, 300 iterations each after warm-up. Cells show the median of the per-process values and [min–max]. O2 is the O binary again, so O against O2 is noise. 1-minute load before each process: 11.6–23.4.

#### ordinary, memory

|Variant|approve p50 µs|approve p95 µs|child_permit p50 µs|child_permit p95 µs|delegate p50 µs|delegate p95 µs|submit p50 µs|submit p95 µs|CPU µs/iteration|Peak RSS MiB|
|---|---|---|---|---|---|---|---|---|---|---|
|O|80 [63–158]|195 [84–287]|27 [23–50]|71 [28–104]|67 [54–132]|164 [80–230]|42 [35–79]|110 [45–173]|344 [239–493]|19.9 [19.4–20.5]|
|A|79 [65–145]|209 [117–276]|26 [24–49]|77 [38–90]|67 [53–116]|170 [106–221]|41 [37–80]|117 [66–147]|357 [261–487]|19.8 [19.4–20.8]|
|B|83 [62–156]|215 [97–295]|27 [22–50]|77 [30–114]|68 [52–124]|185 [74–276]|44 [35–82]|117 [48–164]|370 [235–451]|19.7 [19.5–20.6]|
|AB|79 [61–133]|195 [76–257]|27 [21–46]|72 [28–96]|67 [53–110]|160 [65–210]|41 [31–72]|108 [45–144]|337 [225–429]|19.9 [19.7–20.5]|
|O2|82 [61–132]|185 [80–281]|27 [21–46]|70 [29–103]|68 [52–106]|160 [74–217]|44 [32–73]|105 [48–148]|377 [224–418]|19.9 [19.4–20.5]|

#### ordinary, sqlite

|Variant|approve p50 µs|approve p95 µs|child_permit p50 µs|child_permit p95 µs|delegate p50 µs|delegate p95 µs|submit p50 µs|submit p95 µs|CPU µs/iteration|Peak RSS MiB|
|---|---|---|---|---|---|---|---|---|---|---|
|O|429 [289–614]|873 [444–1211]|92 [57–112]|182 [86–253]|383 [252–527]|754 [397–1032]|184 [116–245]|367 [168–499]|1516 [914–1646]|18.7 [18.3–19.0]|
|A|413 [285–510]|858 [381–1176]|84 [57–106]|180 [97–253]|375 [254–503]|742 [363–1098]|174 [118–205]|358 [181–528]|1411 [898–1668]|18.6 [18.4–19.0]|
|B|421 [310–852]|897 [574–2245]|96 [61–157]|182 [135–497]|396 [276–694]|766 [488–2032]|183 [131–326]|365 [249–1211]|1481 [1063–2132]|18.7 [18.3–18.9]|
|AB|403 [311–781]|887 [641–2005]|91 [58–141]|180 [138–290]|370 [274–684]|773 [578–1524]|179 [128–304]|368 [297–571]|1423 [1106–2078]|18.8 [18.5–19.0]|
|O2|441 [279–683]|1089 [381–1878]|94 [56–140]|209 [79–392]|413 [249–600]|881 [339–1695]|181 [115–299]|431 [160–750]|1496 [869–1970]|18.9 [18.4–19.1]|

#### personal, memory

|Variant|child_permit p50 µs|child_permit p95 µs|delegate p50 µs|delegate p95 µs|root_permit p50 µs|root_permit p95 µs|submit p50 µs|submit p95 µs|CPU µs/iteration|Peak RSS MiB|
|---|---|---|---|---|---|---|---|---|---|---|
|O|31 [22–51]|83 [50–530]|94 [59–136]|191 [118–701]|33 [20–49]|86 [54–439]|71 [42–106]|161 [84–1068]|338 [224–416]|19.1 [18.7–19.3]|
|A|29 [23–65]|74 [32–112]|77 [56–162]|165 [101–269]|28 [22–63]|76 [50–111]|58 [46–136]|142 [74–207]|304 [204–471]|18.9 [18.6–19.6]|
|B|29 [21–48]|73 [31–108]|77 [55–127]|172 [79–272]|28 [19–49]|71 [30–108]|58 [40–93]|142 [60–240]|319 [192–372]|18.8 [18.6–19.4]|
|AB|31 [21–50]|80 [30–102]|85 [53–127]|192 [76–227]|30 [19–49]|81 [32–96]|65 [39–100]|160 [62–200]|332 [188–384]|18.9 [18.7–19.5]|
|O2|28 [22–69]|78 [31–262]|79 [57–168]|183 [74–711]|32 [20–64]|76 [29–231]|56 [42–134]|150 [60–668]|316 [200–480]|18.9 [18.7–19.5]|

#### personal, sqlite

|Variant|child_permit p50 µs|child_permit p95 µs|delegate p50 µs|delegate p95 µs|root_permit p50 µs|root_permit p95 µs|submit p50 µs|submit p95 µs|CPU µs/iteration|Peak RSS MiB|
|---|---|---|---|---|---|---|---|---|---|---|
|O|118 [101–165]|275 [179–340]|407 [332–794]|843 [541–1394]|116 [88–159]|269 [154–335]|189 [160–336]|429 [269–626]|1215 [914–1585]|18.4 [18.1–18.6]|
|A|138 [89–240]|279 [169–1419]|457 [293–998]|901 [520–5899]|129 [87–221]|267 [169–1301]|201 [143–367]|442 [236–2962]|1307 [827–3032]|18.5 [18.2–18.7]|
|B|151 [93–189]|302 [202–419]|475 [308–635]|883 [617–1213]|132 [90–196]|276 [190–377]|215 [152–309]|452 [322–608]|1313 [908–1560]|18.4 [18.1–18.6]|
|AB|143 [108–240]|294 [199–459]|457 [348–744]|910 [599–1606]|130 [98–217]|278 [174–431]|208 [166–381]|467 [304–675]|1271 [979–1781]|18.5 [18.2–18.7]|
|O2|132 [99–182]|298 [235–359]|464 [342–606]|972 [610–1186]|127 [96–171]|287 [189–339]|209 [164–293]|476 [325–571]|1330 [1005–1461]|18.5 [18.1–18.7]|

#### tenure, memory

|Variant|child_permit p50 µs|child_permit p95 µs|delegate p50 µs|delegate p95 µs|root_permit p50 µs|root_permit p95 µs|submit p50 µs|submit p95 µs|CPU µs/iteration|Peak RSS MiB|
|---|---|---|---|---|---|---|---|---|---|---|
|B|29 [21–59]|75 [30–270]|73 [54–143]|176 [111–522]|29 [19–59]|73 [27–140]|57 [39–117]|144 [66–505]|299 [178–475]|18.8 [18.6–19.5]|
|AB|28 [21–44]|65 [30–107]|69 [54–115]|147 [75–254]|27 [20–47]|62 [29–105]|54 [40–88]|116 [62–235]|279 [180–377]|18.8 [18.7–19.3]|

#### tenure, sqlite

|Variant|child_permit p50 µs|child_permit p95 µs|delegate p50 µs|delegate p95 µs|root_permit p50 µs|root_permit p95 µs|submit p50 µs|submit p95 µs|CPU µs/iteration|Peak RSS MiB|
|---|---|---|---|---|---|---|---|---|---|---|
|B|159 [100–442]|306 [190–3220]|484 [314–1472]|923 [523–11323]|143 [98–416]|303 [180–3448]|228 [159–663]|476 [248–4057]|1385 [914–2557]|18.4 [18.1–18.7]|
|AB|165 [100–403]|309 [187–6326]|484 [312–1482]|856 [502–44354]|155 [98–364]|303 [182–6115]|229 [157–631]|465 [234–23931]|1417 [898–2670]|18.5 [18.2–18.8]|

#### list, memory

|Variant|list p50 µs|list p95 µs|CPU µs/iteration|Peak RSS MiB|
|---|---|---|---|---|
|A|1 [1–1]|1 [1–1]|1 [1–1]|14.2 [14.1–14.4]|
|AB|1 [1–1]|1 [1–2]|1 [1–2]|14.2 [14.1–14.5]|

#### list, sqlite

|Variant|list p50 µs|list p95 µs|CPU µs/iteration|Peak RSS MiB|
|---|---|---|---|---|
|A|18 [17–56]|50 [20–86]|26 [20–52]|16.1 [16.0–16.4]|
|AB|17 [16–53]|53 [22–93]|28 [20–51]|16.0 [16.0–16.2]|

#### Paired against O

Each round runs every variant once, in rotating order. Cells show the median ratio to O in the same round and the middle half of rounds. Latency is the sum of the per-operation p50s.

|Mode|Store|Variant|Latency ratio|CPU ratio|
|---|---|---|---|---|
|ordinary|memory|A|1.00 [0.96–1.07]|0.99 [0.93–1.09]|
|ordinary|memory|B|0.97 [0.65–1.33]|0.96 [0.83–1.30]|
|ordinary|memory|AB|1.01 [0.72–1.05]|0.93 [0.81–1.10]|
|ordinary|memory|O2|0.98 [0.76–1.17]|0.93 [0.85–1.19]|
|ordinary|sqlite|A|0.95 [0.89–1.04]|0.97 [0.92–1.01]|
|ordinary|sqlite|B|1.04 [0.96–1.24]|1.00 [0.98–1.21]|
|ordinary|sqlite|AB|1.16 [0.72–1.28]|1.10 [0.86–1.22]|
|ordinary|sqlite|O2|1.03 [0.94–1.23]|1.05 [0.97–1.08]|
|personal|memory|A|1.00 [0.74–1.21]|0.97 [0.80–1.08]|
|personal|memory|B|0.94 [0.68–1.03]|0.89 [0.81–1.04]|
|personal|memory|AB|0.96 [0.88–1.02]|0.99 [0.86–1.04]|
|personal|memory|O2|0.99 [0.90–1.06]|0.95 [0.88–1.00]|
|personal|sqlite|A|1.09 [0.91–1.29]|1.04 [0.91–1.21]|
|personal|sqlite|B|1.24 [0.97–1.32]|1.15 [0.98–1.21]|
|personal|sqlite|AB|1.10 [0.98–1.29]|1.04 [0.96–1.27]|
|personal|sqlite|O2|1.07 [0.96–1.28]|1.09 [0.99–1.15]|

#### Storage calls per operation

|Mode|Store|Operation|Variants|Calls|Total|
|---|---|---|---|---|---|
|ordinary|memory|approve|O, A, B, AB|append 1, epoch 2, get 2, get_by_id 3, head 5, insert_registry 1, read 2, thread 4|20|
|ordinary|memory|child_permit|O, A, B, AB|get 1, head 1, thread 1|3|
|ordinary|memory|delegate|O, A, B, AB|append 2, epoch 1, get 1, get_by_id 3, head 4, insert_registry 1, read 1, thread 2|15|
|ordinary|memory|submit|O, A, B, AB|append 1, get_by_id 1, head 3, insert_registry 1|6|
|ordinary|sqlite|approve|O, A, B, AB|append 1, epoch 2, get 2, get_by_id 3, head 5, insert_registry 1, read 2, thread 4|20|
|ordinary|sqlite|child_permit|O, A, B, AB|get 1, head 1, thread 1|3|
|ordinary|sqlite|delegate|O, A, B, AB|append 2, epoch 1, get 1, get_by_id 3, head 4, insert_registry 1, read 1, thread 2|15|
|ordinary|sqlite|submit|O, A, B, AB|append 1, get_by_id 1, head 3, insert_registry 1|6|
|personal|memory|child_permit|O, A, B, AB|get 1, head 1, registry_value 3, thread 1|6|
|personal|memory|delegate|O, A, B, AB|append 2, epoch 1, get 1, get_by_id 3, head 4, insert_registry 1, read 1, registry_value 3, thread 2|18|
|personal|memory|root_permit|O, A, B, AB|get 1, head 1, registry_value 3, thread 1|6|
|personal|memory|submit|O, A, B, AB|append 1, get_by_id 1, head 2, registry_value 4|8|
|personal|sqlite|child_permit|O, A, B, AB|get 1, head 1, registry_value 3, thread 1|6|
|personal|sqlite|delegate|O, A, B, AB|append 2, epoch 1, get 1, get_by_id 3, head 4, insert_registry 1, read 1, registry_value 3, thread 2|18|
|personal|sqlite|root_permit|O, A, B, AB|get 1, head 1, registry_value 3, thread 1|6|
|personal|sqlite|submit|O, A, B, AB|append 1, get_by_id 1, head 2, registry_value 4|8|
|list|memory|list|A, AB|registry_value 2|2|
|list|sqlite|list|A, AB|registry_value 2|2|
|tenure|memory|child_permit|B, AB|epoch 1, get 1, head 1, registry_value 3, thread 1|7|
|tenure|memory|delegate|B, AB|append 2, epoch 2, get 1, get_by_id 3, head 4, insert_registry 1, read 1, registry_value 3, thread 2|19|
|tenure|memory|root_permit|B, AB|epoch 1, get 1, head 1, registry_value 3, thread 1|7|
|tenure|memory|submit|B, AB|append 1, epoch 1, get_by_id 1, head 2, registry_value 4|9|
|tenure|sqlite|child_permit|B, AB|epoch 1, get 1, head 1, registry_value 3, thread 1|7|
|tenure|sqlite|delegate|B, AB|append 2, epoch 2, get 1, get_by_id 3, head 4, insert_registry 1, read 1, registry_value 3, thread 2|19|
|tenure|sqlite|root_permit|B, AB|epoch 1, get 1, head 1, registry_value 3, thread 1|7|
|tenure|sqlite|submit|B, AB|append 1, epoch 1, get_by_id 1, head 2, registry_value 4|9|

## Appendix: superseded run at 10479db

Not the release commit. The packaged `src/` is identical to 2df6db9, which adds an
example, a changelog edit and the version. The behavior, chain and packaging results
were the same. The paired run had the same design, at load 7.8-9.8, with `rustc` present
before all 160 processes (median 2, at most 21).

|Comparison|Latency|CPU|
|---|---|---|
|O2 / O, default grant (noise)|1.015 [0.996-1.041]|1.016 [0.998-1.061]|
|AB / O, default grant|1.009 [0.983-1.057]|1.007 [0.972-1.050]|
|AB, tenure-bound / default|1.086 [1.064-1.116]|1.102 [1.061-1.117]|
