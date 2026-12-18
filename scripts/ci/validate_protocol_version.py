#!/usr/bin/env python3
import argparse
import re
import sys
from pathlib import Path


PROTOCOL_VERSION_FILE = (
    Path(__file__).resolve().parents[2]
    / "community/base/src/main/scala/com/digitalasset/canton/version/ProtocolVersion.scala"
)


def stable_versions(source: str) -> list[str]:
    declarations = re.findall(r"(?m)^\s*val\s+stable\b", source)
    stable_list = re.findall(
        r"(?m)^\s*val\s+stable\s*:\s*NonEmpty\s*\[\s*List\s*\[\s*"
        r"StableProtocolVersion\s*\]\s*\]\s*=\s*NonEmpty\.mk\s*\(\s*"
        r"List\s*,\s*([^()]*)\)[ \t]*(?://[^\n]*)?$",
        source,
    )
    if len(declarations) != 1 or len(stable_list) != 1:
        raise ValueError("Could not uniquely parse the stable protocol version list")

    entries = [entry.strip() for entry in stable_list[0].split(",")]
    if entries and entries[-1] == "":
        entries.pop()
    if not entries or any(
        not re.fullmatch(r"ProtocolVersion\.v[0-9]+", entry) for entry in entries
    ):
        raise ValueError("Unexpected entry in the stable protocol version list")
    if len(entries) != len(set(entries)):
        raise ValueError("Duplicate entry in the stable protocol version list")

    versions = []
    for entry in entries:
        name = entry.removeprefix("ProtocolVersion.")
        definitions = re.findall(rf"(?m)^\s*lazy\s+val\s+{name}\b", source)
        values = re.findall(
            rf"(?m)^\s*lazy\s+val\s+{name}\s*:\s*"
            r"ProtocolVersionWithStatus\s*\[\s*ProtocolVersionAnnotation\.Stable\s*\]"
            r"\s*=\s*ProtocolVersion\.createStable\s*\(\s*([0-9]+)\s*\)"
            r"[ \t]*(?://[^\n]*)?$",
            source,
        )
        if len(definitions) != 1 or len(values) != 1:
            raise ValueError(f"Could not uniquely parse stable protocol version {name}")
        versions.append(values[0])

    if len(versions) != len(set(versions)):
        raise ValueError("Duplicate stable protocol version value")
    return versions


def main() -> int:
    parser = argparse.ArgumentParser(description="Validate a stable or dev protocol version")
    parser.add_argument("version")
    args = parser.parse_args()

    try:
        versions = stable_versions(PROTOCOL_VERSION_FILE.read_text(encoding="utf-8")) + ["dev"]
    except (OSError, ValueError) as error:
        print(f"Protocol version validation failed: {error}", file=sys.stderr)
        return 1

    if args.version not in versions:
        print(
            f"Unsupported protocol version {args.version!r}. Allowed versions: {', '.join(versions)}",
            file=sys.stderr,
        )
        return 1

    print(f"Protocol version {args.version} is supported.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
