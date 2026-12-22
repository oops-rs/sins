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
