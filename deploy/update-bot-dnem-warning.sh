#!/usr/bin/env bash
# One-command bot image update for the ДнЕМ compound-warning parser change.
#
# This update adds no database migration: migration 016 is already applied.
# It delegates to deploy/update-bot.sh, which refuses any pending migration
# before mutation, pins the running images, builds the new bot without stopping
# services, verifies embedded migrations, recreates only the bot, and restarts
# the proxy. It does not create a stopped-state backup when no migration is
# pending. Environment, database, profiles and TLS are left unchanged.
#
# Run as the deployment user from any directory:
#   /home/default/projects/energy-mk/deploy/update-bot-dnem-warning.sh

set -Eeuo pipefail
export LC_ALL=C LANG=C

SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P) || {
  printf 'ERROR: cannot resolve deploy directory\n' >&2
  exit 1
}
exec "$SCRIPT_DIR/update-bot.sh" --yes
