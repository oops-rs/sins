# What 0.10 removed, in an older log

`tests/retired.rs` opens a log that SINS 0.9.1 wrote and compares the task board
with the one that release showed for it. The log holds batch plans, seat grants
and a message of a configured trigger: requests that were released, refused,
approved by a person, answered or left open, and two that the release had not
judged when it stopped.

`write.rs` writes that log and notes the board and the commands. To write it again:

```sh
bash verification/retired/write.sh /path/to/new-directory
```

It needs the published 0.9.1 and its dependencies in Cargo's cache, and uses only
a temporary SQLite file and synthetic identities. Copy `0.9.1.sql` and
`0.9.1.json` to `tests/retired/`.
