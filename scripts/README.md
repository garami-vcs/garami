# Conformance Scripts

`oracle-local.sh` builds the same small history in Git-backed and Ukemi-backed repositories and
compares normalized graphs, refs, file lists, contents, symlinks, and undo/redo behavior.

Run it with the stock jj binary produced by the integrated source tree:

```sh
JJ_BIN=/path/to/jj bash scripts/oracle-local.sh
```

On macOS, ordinary Ukemi commands run under a network-denying sandbox. On other systems, callers
should wrap the script in their platform's network namespace or sandbox. Every Ukemi command runs
with a failing `git` executable first on `PATH`, and the script rejects any `.git` directory under
the native repository. Restricted macOS runners that forbid `sandbox-exec` may set
`GARAMI_ORACLE_DISABLE_NETWORK_SANDBOX=1`; this retains the Git-process prohibition but makes
network isolation an explicit test omission.

The oracle intentionally compares semantic observations rather than backend object IDs, operation
IDs, or progress output. Its exact description selectors include jj's trailing newline because
`jj new -m` stores the complete description, not only its first line.
