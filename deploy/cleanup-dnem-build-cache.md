# Clean up the failed ДнЕМ build artifacts

The third image build reached the final Go build layer but failed while
unpacking it into `~/.local/share/containers/storage/overlay-layers/tmp/` with
`no space left on device`.

Observed read-only on 2026-12-04:

- `/`, `/home`, `/opt`, `/var`: one btrfs filesystem, ~625 MiB free; inode
  accounting is not exposed (`df -i` reports 0/0);
- `podman system df`: 206 images (10.5 GB), two running production containers,
  48 inactive local volumes;
- one untagged, container-unused failed-build layer `0ffcb269…`, ~1.08 GiB,
  created at 18:31:50Z with a `go mod download` layer;
- rebuildable user caches: pip ~555 MiB, uv ~505 MiB, Playwright ~681 MiB,
  bun ~690 MiB, Go build ~44 MiB (~2.4 GiB).

The script defaults to **inventory/dry-run**: it verifies the recorded live
image IDs and containers, confirms the failed layer is untagged and unused,
prints exact sizes and free space, then exits without changes. With `--apply`
it asks once (`[y/N]`) before removing only the inventoried items. Expected
reclaim: about **3.5 GiB**, leaving roughly 4.1 GiB free.

```sh
deploy/cleanup-dnem-build-cache.sh            # inventory/dry-run, no changes
deploy/cleanup-dnem-build-cache.sh --apply     # one prompt, then cleanup
```

The cache directories are shared tool caches; they are rebuilt or re-downloaded
on next use. If that is not acceptable, answer `N`.

Never touched: tagged images (including every rollback/backup pin), containers,
volumes, repo `temp/` files, root-owned `/var/tmp/fb14.tar`, other projects'
images/caches, the database, `.env`, TLS, verified backups and rollout state.
There is no `podman prune`, no tag change and no build retry. The script stops
if a protected image moved, either production container is down, or the failed
layer is no longer the recorded untagged image.

During validation the recorded failed layer and most caches disappeared
through an external cleanup (206 → 113 images; free space ~863 MiB). The
script treats already-absent artifacts as a no-op rather than failing; its
default inventory is the way to see what remains. No tagged image, rollback
pin, backup, container or volume was removed by this work.

After it succeeds, re-run the updater:

```sh
deploy/cleanup-dnem-build-cache.sh             # confirm new free space
deploy/update-bot-dnem-warning.sh
```

The updater still refuses pending migrations and does not repeat the
stopped-state backup when none are pending.
