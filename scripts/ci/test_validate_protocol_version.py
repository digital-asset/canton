import subprocess
import sys
import unittest
from pathlib import Path

import validate_protocol_version

SOURCE = """
  val stable: NonEmpty[List[StableProtocolVersion]] =
    NonEmpty.mk(List, ProtocolVersion.v36, ProtocolVersion.v37, ProtocolVersion.v38)
  lazy val v36: ProtocolVersionWithStatus[ProtocolVersionAnnotation.Stable] =
    ProtocolVersion.createStable(36)
  lazy val v37: ProtocolVersionWithStatus[ProtocolVersionAnnotation.Stable] =
    ProtocolVersion.createStable(37)
  lazy val v38: ProtocolVersionWithStatus[ProtocolVersionAnnotation.Stable] =
    ProtocolVersion.createStable(38)
"""


class ValidateProtocolVersionTest(unittest.TestCase):
    def test_reads_stable_versions(self):
        self.assertEqual(validate_protocol_version.stable_versions(SOURCE), ["36", "37", "38"])

    def test_handles_multiline_and_future_versions(self):
        source = SOURCE.replace(
            "ProtocolVersion.v38)",
            "ProtocolVersion.v38,\n      ProtocolVersion.v39,\n    )",
        )
        source += """
  lazy val v39: ProtocolVersionWithStatus[ProtocolVersionAnnotation.Stable] =
    ProtocolVersion.createStable(39)
"""
        self.assertEqual(
            validate_protocol_version.stable_versions(source), ["36", "37", "38", "39"]
        )

    def test_rejects_unexpected_or_ambiguous_source(self):
        cases = [
            SOURCE.replace("NonEmpty.mk(List,", "List("),
            SOURCE.replace("ProtocolVersion.v38", "ProtocolVersion.dev"),
            SOURCE.replace("ProtocolVersion.v38)", "ProtocolVersion.v36)"),
            SOURCE.replace("createStable(38)", "createStable(36)"),
            SOURCE.replace("createStable(38)", "other(38)"),
            SOURCE.replace("createStable(38)", "createStable(38).changed"),
            SOURCE + SOURCE,
        ]
        for source in cases:
            with self.subTest(source=source), self.assertRaises(ValueError):
                validate_protocol_version.stable_versions(source)

    def test_command_against_repository_source(self):
        script = Path(validate_protocol_version.__file__)
        versions = validate_protocol_version.stable_versions(
            validate_protocol_version.PROTOCOL_VERSION_FILE.read_text(encoding="utf-8")
        )
        for version in [*versions, "dev"]:
            with self.subTest(version=version):
                result = subprocess.run(
                    [sys.executable, str(script), version], capture_output=True, text=True
                )
                self.assertEqual(result.returncode, 0, result.stderr)

        for version in ["130", "", "garbage"]:
            with self.subTest(version=version):
                result = subprocess.run(
                    [sys.executable, str(script), version], capture_output=True, text=True
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("Allowed versions:", result.stderr)


if __name__ == "__main__":
    unittest.main()
