# Clean up the operator-approved obsolete artifacts

Operator-approved on 2026-12-04, including explicit irreversible volume/data
deletion. The script removes **only** these items and nothing else:

| Resource | Frozen full ID / path | Read-only size |
|---|---|---|
| `localhost/task83-run11:prepared` | `c2a94e055ef9…` | 2898 MB |
| `localhost/omp-station-acceptance-nss-complete:20261103` | `ae1e803e95da…` | 2890 MB |
| `mcr.microsoft.com/playwright:v1.52.0-noble` | `802d8bbf9801…` | 4860 MB |
| five untagged intermediates | `445e54cc8948…`, `0f6e8770660e…`, `80a046e01168…`, `34924394915d…`, `150c976d666a…` | shared layers |
| `omp-test-ollama` | local volume, data under `…/volumes/omp-test-ollama/_data` | 366 MB data |
| `omp-stage3-fresh-prep-20261026-181404` | local volume, data under `…/volumes/omp-stage3-fresh-prep-20261026-181404/_data` | 91 MB data |

The five intermediates are a single-parent/single-child chain between the
playwright image and the task83 image: no tags, no containers and no other
children. That is the proof of exclusivity to the two approved builds; they are
removed leaf-to-root. All other untagged images and intermediates are
**excluded** — exclusivity was not proven for them.

The image sizes are per-image and share Ubuntu base layers: **do not sum them as reclaimed space**. Only the volume figures are data bytes.

Default is **inventory/dry-run**. `--apply` prints the inventory, freezes the
displayed candidate list and the directory identities (device, inode, birth) of
each approved volume's parent and `_data` directory, asks one `[y/N]`, then
rechecks every guard after the prompt. If any approved image, intermediate or
volume appears after the prompt, the run stops before the first removal;
displayed items that disappeared are skipped. Every still-present volume is
compared with its frozen identity before any removal and again immediately
before its own removal; a missing birth time or a changed identity stops the
run. Removal is leaf-to-root: task83, the five intermediates, playwright, then
the independent acceptance image. Already-absent candidates are a no-op. The
repo temp tree is not a candidate and is preserved untouched.

**Keep all other writers and cleanup processes quiescent** from the initial
inventory until the run ends: do not run concurrent Podman cleanup or
volume/tag changes. A late mismatch can be detected only after earlier
removals, so **there is no rollback**: the replaced volume is left in place,
but already removed images or volumes stay removed.

```sh
deploy/cleanup-approved-resources.sh             # inventory/dry-run, no changes
deploy/cleanup-approved-resources.sh --apply     # one prompt, then cleanup
```

**Exact operator command:**

```sh
cd /home/default/projects/energy-mk && deploy/cleanup-approved-resources.sh --apply
```

The repo temp tree `temp/named-profiles-disposable.2230vm8l` is deliberately
**excluded**: it is never inventoried, identity-checked or removed, and is
preserved unconditionally (its filesystem reports no birth metadata).

Never touched: any additional or moved tag on an approved ID, any container
using an approved image or volume, the two running production containers and
every rollback/backup pin, all other images (including NewsQuarry and Stage13),
volumes, tagged intermediates, the database, `.env`, TLS, verified backups,
the repo temp tree and active rollout state. There is no `-f`/`--force`, no
`--all`, no prune, no broad `rm` and no build retry. `podman rmi --no-prune`
prevents incidental removal of unrelated dangling images; `podman volume rm`
is unforced. Volume identity, driver, exact data path, ownership, and symlinks
in the path are validated before and after the prompt, and directory
device/inode/birth identities are frozen and rechecked before each volume
removal.

Offline checks (no live cleanup): `bash -n deploy/cleanup-approved-resources.sh`
and `deploy/tools/cleanup-approved-resources-test.sh` (stubbed `podman` and a
throwaway repo/HOME; the throwaway temp tree carries an `evidence` sentinel and
is asserted intact after every `--apply` case, so the real temp tree is never
used).
