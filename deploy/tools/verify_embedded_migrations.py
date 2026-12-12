#!/usr/bin/env python3
"""Read-only check of migration names and bodies embedded in a Go binary.

Usage:
    python3 deploy/tools/verify_embedded_migrations.py \
        --binary FILE --migration-dir DIR --expected-count N \
        [--log-level LEVEL] [--request-id ID]

The verifier never executes the binary, opens a database, writes files, or
prints binary/SQL contents.  A candidate passes only when:

  * the repository holds exactly N .sql migrations;
  * each embedded migration name appears exactly once in the binary and the
    embedded name set equals the repository name set;
  * every complete repository migration body occurs as one contiguous byte
    sequence in the binary (Go embed preserves file bytes verbatim).

Log records go to stderr only (timestamp, component, level, correlation ID).
No file handler is configured, so logging cannot grow without bound.
"""

from __future__ import annotations

import argparse
import logging
import os
import re
import sys
import uuid
from dataclasses import dataclass
from pathlib import Path

COMPONENT = "verify_embedded_migrations"
DEFAULT_LOG_LEVEL = "INFO"
LOG_LEVELS = {
    "DEBUG": logging.DEBUG,
    "INFO": logging.INFO,
    "WARNING": logging.WARNING,
    "ERROR": logging.ERROR,
}

# Go embed.FS stores canonical names as "migrations/NAME.sql" string
# constants, but the linker also keeps standalone "NAME.sql" tokens and packs
# strings contiguously in rodata, so ".sql" has no reliable trailing
# delimiter. The name grammar itself is the boundary: the greedy name group
# keeps a longer name from being reported as a shorter one.
_CANONICAL_NAME_RE = re.compile(rb"migrations/([0-9]{3,}_[A-Za-z0-9_]+)\.sql")
_BARE_NAME_RE = re.compile(rb"(?<![A-Za-z0-9_/])([0-9]{3,}_[A-Za-z0-9_]+)\.sql")

_REQUEST_ID_RE = re.compile(r"[A-Za-z0-9_-]{1,64}\Z")

MAX_BINARY_BYTES = 1 << 30
MAX_BODY_BYTES = 64 << 20


class VerificationError(Exception):
    """A verification failure whose message is safe to log.

    Messages only contain file names, counts, and digests -- never binary or
    SQL contents.
    """


@dataclass(frozen=True)
class VerificationResult:
    names: tuple[str, ...]
    migration_count: int


def repository_migrations(directory: Path) -> dict[str, bytes]:
    """Load repository migration bodies, keyed by exact file name."""
    if not directory.is_dir():
        raise VerificationError("migration directory is not a directory")
    bodies: dict[str, bytes] = {}
    for entry in sorted(directory.iterdir()):
        if not entry.is_file() or not entry.name.endswith(".sql"):
            continue
        body = entry.read_bytes()
        if not body:
            raise VerificationError(f"empty migration body: {entry.name}")
        if len(body) > MAX_BODY_BYTES:
            raise VerificationError(
                f"migration body exceeds {MAX_BODY_BYTES} bytes: {entry.name}"
            )
        bodies[entry.name] = body
    if not bodies:
        raise VerificationError("migration directory contains no .sql files")
    return bodies


def discover_embedded_names(binary: bytes) -> dict[str, int]:
    """Map embedded migration names to their occurrence counts.

    Canonical embed.FS names are preferred; a bare token is only counted for
    names with no canonical occurrence, so a linker-kept standalone copy of a
    name is not misreported as a duplicate embedding.
    """
    counts: dict[str, int] = {}
    for match in _CANONICAL_NAME_RE.finditer(binary):
        name = match.group(1).decode("ascii") + ".sql"
        counts[name] = counts.get(name, 0) + 1
    bare: dict[str, int] = {}
    for match in _BARE_NAME_RE.finditer(binary):
        name = match.group(1).decode("ascii") + ".sql"
        bare[name] = bare.get(name, 0) + 1
    for name, count in bare.items():
        counts.setdefault(name, count)
    return counts


def verify_binary(
    binary_path: Path, migration_dir: Path, expected_count: int
) -> VerificationResult:
    """Verify candidate binary against the repository migration set."""
    if expected_count < 1:
        raise VerificationError("expected-count must be a positive integer")
    if not binary_path.is_file():
        raise VerificationError("binary path is not a regular file")
    size = binary_path.stat().st_size
    if size == 0:
        raise VerificationError("binary file is empty")
    if size > MAX_BINARY_BYTES:
        raise VerificationError(f"binary exceeds {MAX_BINARY_BYTES} bytes")

    binary = binary_path.read_bytes()
    repo = repository_migrations(migration_dir)
    embedded = discover_embedded_names(binary)

    problems: list[str] = []
    if len(repo) != expected_count:
        problems.append(
            f"repository migration count {len(repo)} != expected {expected_count}"
        )
    if len(embedded) != expected_count:
        problems.append(
            f"embedded migration name count {len(embedded)} != expected {expected_count}"
        )

    duplicates = sorted(name for name, count in embedded.items() if count > 1)
    if duplicates:
        problems.append("duplicate embedded migration names: " + ", ".join(duplicates))

    missing = sorted(set(repo) - set(embedded))
    if missing:
        problems.append("missing embedded migration names: " + ", ".join(missing))

    extra = sorted(set(embedded) - set(repo))
    if extra:
        problems.append("embedded names absent from repository: " + ", ".join(extra))

    absent_bodies = sorted(name for name, body in repo.items() if body not in binary)
    if absent_bodies:
        problems.append("bodies not embedded verbatim: " + ", ".join(absent_bodies))

    if problems:
        raise VerificationError("; ".join(problems))

    return VerificationResult(
        names=tuple(sorted(repo)), migration_count=len(repo)
    )


def resolve_log_level(cli_value: str | None) -> str:
    """Resolve the configured level from the CLI or environment safely."""
    raw = cli_value or os.environ.get("ENERGYMK_LOG_LEVEL", DEFAULT_LOG_LEVEL)
    if not isinstance(raw, str) or not re.fullmatch(r"[A-Za-z]+", raw):
        return DEFAULT_LOG_LEVEL
    level = raw.strip().upper()
    return level if level in LOG_LEVELS else DEFAULT_LOG_LEVEL


def make_logger(
    request_id: str, level_name: str
) -> tuple[logging.LoggerAdapter, logging.StreamHandler]:
    """Create a stderr-only logger with structured, inject-safe fields."""
    logger = logging.getLogger(f"{COMPONENT}.{request_id}")
    logger.setLevel(LOG_LEVELS[level_name])
    logger.propagate = False
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(
        logging.Formatter(
            "%(asctime)s %(levelname)s component=%(component)s "
            "request_id=%(request_id)s %(message)s",
            datefmt="%Y-%m-%dT%H:%M:%S%z",
        )
    )
    logger.addHandler(handler)
    return logging.LoggerAdapter(
        logger, {"component": COMPONENT, "request_id": request_id}
    ), handler


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--binary", required=True, type=Path, help="candidate binary")
    parser.add_argument(
        "--migration-dir", required=True, type=Path, help="repository migration directory"
    )
    parser.add_argument(
        "--expected-count", required=True, type=int, help="exact migration count"
    )
    parser.add_argument("--log-level", help="DEBUG, INFO, WARNING, or ERROR")
    parser.add_argument("--request-id", help="opaque correlation ID")
    return parser


def run(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    request_id = args.request_id or uuid.uuid4().hex[:16]
    if not _REQUEST_ID_RE.fullmatch(request_id):
        print("invalid --request-id", file=sys.stderr)
        return 2

    level_name = resolve_log_level(args.log_level)
    log, handler = make_logger(request_id, level_name)
    try:
        log.info(
            "verification started (expected=%d, level=%s)",
            args.expected_count,
            level_name,
        )
        result = verify_binary(args.binary, args.migration_dir, args.expected_count)
        log.debug(
            "verified %d migrations: %s",
            result.migration_count,
            ", ".join(result.names),
        )
        log.info("verification passed (count=%d)", result.migration_count)
        return 0
    except Exception as exc:
        # Messages are composed from names/counts only; no binary or SQL bytes
        # are ever included. exc_info supplies the required traceback.
        log.error("verification failed: %s", exc, exc_info=True)
        return 1
    finally:
        log.logger.removeHandler(handler)
        handler.close()


def main() -> None:
    sys.exit(run())


if __name__ == "__main__":
    main()
