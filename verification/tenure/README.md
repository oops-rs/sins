# Tenure-bound grants across a downgrade

`downgrade.sh` checks what SINS 0.4.0 does with a log that holds grants from
`issue_tenure_grant`. Run it from the repository root. It needs `git`, `tar`
and the locked dependencies, and it uses only temporary SQLite files and
synthetic identities.

```sh
verification/tenure/downgrade.sh
```

1. This checkout writes two logs, one inside the tenure of its bound grant
   and one after the Chair left and returned. Each also holds a default grant.
2. 0.4.0, extracted with `git archive`, opens both with `v040.rs`. Every use
   of the bound ID must fail. Default grants and new default grants must work.
3. This checkout opens both again. The bound grant is usable inside its
   tenure and stays ended after the Chair returned.

Pass an existing directory to keep the 0.4.0 checkout and the logs. The script
makes a new `tenure-lab.*` directory inside it, prints its path and leaves
everything else there alone. `SINS_BASE` selects another commit and
`SINS_JOBS` the build parallelism.

## Releases before 0.4.0

`older.py` opens copies of the same two logs with every published release and
then with this checkout. It needs Python 3.11+ and the published packages in
Cargo's cache (`verification/compat/run.py --fetch` gets them). The new
directory it is given keeps the builds, the logs and `observed.json`.

```sh
python3 verification/tenure/older.py /path/to/new-directory
```

- 0.1.0, 0.2.0 and 0.3.0 give no permit and allocate no child for a personal
  request, bound or default. They read the whole history and can append to it.
- They do not retire personal grants. A session dismissed and appointed again
  there finds its unexpired grants usable after an upgrade, both kinds alike.
  0.4.0 and this version retire them at the dismissal.
- A Chair change made by any release ends a bound grant for this version.
