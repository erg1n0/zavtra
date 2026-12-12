#!/usr/bin/env python3
"""Focused tests for deploy/tools/verify_embedded_migrations.py.

All fixtures are tiny synthetic byte blobs: no Go builds, Podman, databases,
or live operations are involved.
"""

from __future__ import annotations

import contextlib
import io
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import verify_embedded_migrations as verifier  # noqa: E402

CORE = b"CREATE TABLE core (id INTEGER);\nINSERT INTO core VALUES (1);\n"
SECOND = b"CREATE TABLE second (name TEXT);\nINSERT INTO second VALUES ('x');\n"
ORPHAN = b"CREATE TABLE orphan (id INTEGER);\n"


class VerifyEmbeddedMigrationsTest(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory(prefix="verify-embedded-migrations-")
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.migration_dir = root / "migrations"
        self.migration_dir.mkdir()
        self.bodies = {"001_core.sql": CORE, "002_second.sql": SECOND}
        for name, body in self.bodies.items():
            (self.migration_dir / name).write_bytes(body)
        self.binary = root / "candidate-binary"

    def write_binary(self, records: list[tuple[str, bytes]]) -> Path:
        payload = b"\x7fELF synthetic-fixture-header\x00"
        for name, body in records:
            payload += (
                b"\x00migrations/" + name.encode("ascii") + b"\x00" + body + b"\x00"
            )
        self.binary.write_bytes(payload)
        return self.binary

    def write_binary_bare(self, records: list[tuple[str, bytes]]) -> Path:
        """Fixture whose name tokens are bare, without a migrations/ prefix."""
        payload = b"\x7fELF synthetic-fixture-header\x00"
        for name, body in records:
            payload += b"\x00" + name.encode("ascii") + b"\x00" + body + b"\x00"
        self.binary.write_bytes(payload)
        return self.binary

    def verify(self, records: list[tuple[str, bytes]]) -> None:
        verifier.verify_binary(self.write_binary(records), self.migration_dir, 2)

    def assert_failure(self, records: list[tuple[str, bytes]], fragment: str) -> str:
        with self.assertRaises(verifier.VerificationError) as caught:
            self.verify(records)
        message = str(caught.exception)
        self.assertIn(fragment, message)
        # Diagnostics must never echo binary or SQL payload bytes.
        self.assertNotIn(b"CREATE TABLE".decode("ascii"), message)
        self.assertNotIn(b"INSERT INTO".decode("ascii"), message)
        return message

    def test_valid_candidate(self) -> None:
        result = verifier.verify_binary(
            self.write_binary(list(self.bodies.items())), self.migration_dir, 2
        )
        self.assertEqual(result.migration_count, 2)
        self.assertEqual(result.names, tuple(sorted(self.bodies)))

    def test_missing_name_is_rejected(self) -> None:
        self.assert_failure([("001_core.sql", CORE)], "missing embedded migration names")

    def test_extra_name_is_rejected(self) -> None:
        self.assert_failure(
            list(self.bodies.items()) + [("003_orphan.sql", ORPHAN)],
            "embedded names absent from repository",
        )

    def test_duplicate_name_is_rejected(self) -> None:
        self.assert_failure(
            list(self.bodies.items()) + [("001_core.sql", CORE)],
            "duplicate embedded migration names",
        )

    def test_altered_body_is_rejected(self) -> None:
        altered = CORE.replace(b"CREATE TABLE", b"CREATE TABLX")
        records = [("001_core.sql", altered), ("002_second.sql", SECOND)]
        self.assert_failure(records, "bodies not embedded verbatim")

    def test_bare_names_without_migrations_prefix_are_detected(self) -> None:
        # Go may store the migration name as a standalone string constant,
        # with no contiguous "migrations/" prefix.
        binary = self.write_binary_bare(list(self.bodies.items()))
        result = verifier.verify_binary(binary, self.migration_dir, 2)
        self.assertEqual(result.names, tuple(sorted(self.bodies)))
        self.assertEqual(result.migration_count, 2)

    def test_packed_string_table_names_are_detected(self) -> None:
        # Go packs rodata strings contiguously, so ".sql" can be immediately
        # followed by alphanumeric bytes from the next string constant.
        payload = b"\x7fELF synthetic-fixture-header\x00"
        for name, body in self.bodies.items():
            payload += (
                b"\x00migrations/"
                + name.encode("ascii")
                + b".sqlNEXTSTRING"
                + b"\x00"
                + body
                + b"\x00"
            )
        self.binary.write_bytes(payload)
        result = verifier.verify_binary(self.binary, self.migration_dir, 2)
        self.assertEqual(result.names, tuple(sorted(self.bodies)))

    def test_prefixed_and_bare_form_of_same_name_count_once(self) -> None:
        # The linker keeps both the canonical "migrations/NAME.sql" string and,
        # for some migrations, a standalone "NAME.sql" string. That is one
        # embedded migration, not a duplicate.
        payload = b"\x7fELF synthetic-fixture-header\x00"
        for name, body in self.bodies.items():
            payload += (
                b"\x00migrations/" + name.encode("ascii") + b"\x00" + body + b"\x00"
            )
        payload += b"\x00001_core.sql\x00"
        self.binary.write_bytes(payload)
        result = verifier.verify_binary(self.binary, self.migration_dir, 2)
        self.assertEqual(result.names, tuple(sorted(self.bodies)))

    def test_partial_body_is_rejected(self) -> None:
        records = [(name, body[:16]) for name, body in self.bodies.items()]
        self.assert_failure(records, "bodies not embedded verbatim")

    def test_wrong_expected_count_is_rejected(self) -> None:
        binary = self.write_binary(list(self.bodies.items()))
        with self.assertRaises(verifier.VerificationError) as caught:
            verifier.verify_binary(binary, self.migration_dir, 3)
        self.assertIn("repository migration count 2 != expected 3", str(caught.exception))

    def test_cli_success_logs_structured_fields_without_payload(self) -> None:
        binary = self.write_binary(list(self.bodies.items()))
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr):
            code = verifier.run(
                [
                    "--binary", str(binary),
                    "--migration-dir", str(self.migration_dir),
                    "--expected-count", "2",
                    "--log-level", "DEBUG",
                    "--request-id", "unit-success-1",
                ]
            )
        output = stderr.getvalue()
        self.assertEqual(code, 0)
        self.assertRegex(
            output,
            r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}[+-]\d{4} DEBUG "
            r"component=verify_embedded_migrations request_id=unit-success-1",
        )
        self.assertIn("verification passed", output)
        self.assertNotIn("CREATE TABLE", output)
        self.assertNotIn(verifier.COMPONENT + ".log", output)

    def test_cli_failure_has_traceback_without_payload(self) -> None:
        binary = self.write_binary([("001_core.sql", CORE)])
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr):
            code = verifier.run(
                [
                    "--binary", str(binary),
                    "--migration-dir", str(self.migration_dir),
                    "--expected-count", "2",
                    "--request-id", "unit-failure-1",
                ]
            )
        output = stderr.getvalue()
        self.assertEqual(code, 1)
        self.assertIn("Traceback (most recent call last)", output)
        self.assertIn("component=verify_embedded_migrations", output)
        self.assertIn("request_id=unit-failure-1", output)
        self.assertIn("missing embedded migration names", output)
        self.assertNotIn("CREATE TABLE", output)


if __name__ == "__main__":
    unittest.main()
