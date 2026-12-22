# Appointed chairs and secretaries across releases

`run.py` checks what each published release does with a log that holds an
appointed chair, the work it assigned, its secretary, two requests that
secretary handed it, one accepted, and one from another committee. It needs Python 3.11+ and the
published packages in Cargo's cache (`verification/compat/run.py --fetch` gets
them). The new directory it is given keeps the builds, the logs and
`observed.json`. All identities are synthetic.

```sh
python3 verification/appointment/run.py /path/to/new-directory
```

This checkout writes one log, and each release from 0.6.0 on writes its own.
Each release opens copies of the first, and of its own if it wrote one: to read
it, to use it (retry the request, send more work, delegate from it) and to name
another chair. This checkout then opens each copy again and accepts the other requests.

- Every release keeps the events as written. 0.5.0 and earlier give no
  permit for the work or the accepted request.
- 0.5.0 and earlier refuse a retry of either request with 409. They never file it twice.
- 0.5.0 and earlier cannot decode a task view that holds the work.
- The secretary stays appointed. After the upgrade the chair can accept what was
  waiting.
- 0.6.0 and later refuse to name another chair. Naming one in 0.5.0 or earlier
  ends the chair's appointment, and with it all three requests. Reading or using
  the log does not.
