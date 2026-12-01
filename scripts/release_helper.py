"""Shared version verification and GitHub Release preparation helpers for CI."""

from __future__ import annotations

import argparse
import re
import sys
import tomllib
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

_PEP440_RE = re.compile(
    r"^v?(?P<release>\d+(?:\.\d+)*)"
    r"(?:(?P<pre>(?:a|b|rc)\d+))?"
    r"(?:\.post(?P<post>\d+))?"
    r"(?:(?P<dev>\.dev\d+))?$"
)


@dataclass(frozen=True, slots=True)
class ParsedPep440:
    """Subset of PEP 440 version semantics needed for release channel selection."""

    raw: str
    release_key: tuple[int, ...]
    post: int
    is_prerelease: bool

    def stable_sort_key(self) -> tuple[tuple[int, ...], int]:
        """Ordering key for final/post releases (`0.2.0` < `0.2.0.post1` < `0.2.1`)."""
        return (self.release_key, self.post)


def parse_pep440(raw: str) -> ParsedPep440:
    """Parses a PEP 440 version string (with optional leading ``v``)."""
    text = raw.strip()
    match = _PEP440_RE.match(text)
    if match is None:
        raise ValueError(f"invalid PEP 440 version: {raw!r}")

    parts = tuple(int(segment) for segment in match.group("release").split("."))
    while len(parts) > 1 and parts[-1] == 0:
        parts = parts[:-1]

    post_str = match.group("post")
    post = int(post_str) if post_str is not None else -1
    is_prerelease = bool(match.group("pre") or match.group("dev"))
    return ParsedPep440(
        raw=text,
        release_key=parts,
        post=post,
        is_prerelease=is_prerelease,
    )


def extract_changelog_section(
    changelog_text: str,
    version: str,
    *,
    repo_url: str | None = None,
    tag: str | None = None,
) -> str:
    """Extracts and validates the ``## [<version>]`` section from ``CHANGELOG.md``."""
    header = f"## [{version}]"
    section_lines: list[str] = []
    found = False

    for line in changelog_text.splitlines():
        if line.startswith("## ["):
            if found:
                break
            if line == header or line.startswith(f"{header} "):
                found = True
            continue
        if found:
            section_lines.append(line)

    if not found:
        raise ValueError(f"CHANGELOG.md has no '{header}' section")

    body = "\n".join(section_lines).strip()
    if not body:
        raise ValueError(f"CHANGELOG.md section '{header}' is empty")

    if repo_url is not None and tag is not None:
        blob_prefix = f"]({repo_url.rstrip('/')}/blob/{tag}/docs/"
        body = body.replace("](docs/", blob_prefix)

    return f"{body}\n"


def verify_repo_versions(repo_root: Path, ref: str, ref_name: str) -> str:
    """Verifies Cargo/pyproject version parity and tag CHANGELOG readiness."""
    with (repo_root / "pyproject.toml").open("rb") as f:
        py_ver = str(tomllib.load(f)["project"]["version"])
    with (repo_root / "Cargo.toml").open("rb") as f:
        cargo_ver = str(tomllib.load(f)["workspace"]["package"]["version"])
    with (repo_root / "crates" / "pyxoms" / "Cargo.toml").open("rb") as f:
        crate_ver = str(tomllib.load(f)["dependencies"]["xoms-core"]["version"])

    if not (py_ver == cargo_ver == crate_ver):
        raise ValueError(
            f"version mismatch: pyproject={py_ver} workspace={cargo_ver} xoms-core-dep={crate_ver}"
        )

    parse_pep440(py_ver)

    if ref.startswith("refs/tags/v"):
        expected = f"v{py_ver}"
        if ref_name != expected:
            raise ValueError(f"tag {ref_name!r} does not match package version {expected!r}")
        changelog_text = (repo_root / "CHANGELOG.md").read_text(encoding="utf-8")
        extract_changelog_section(changelog_text, py_ver)

    return py_ver


def compute_release_channel(tag: str, existing_stable_tags: Sequence[str]) -> tuple[bool, bool]:
    """Computes ``(prerelease, make_latest)`` for a GitHub release tag."""
    if not tag.startswith("v"):
        raise ValueError(f"release tag must start with 'v': {tag!r}")

    target = parse_pep440(tag[1:])
    if target.is_prerelease:
        return (True, False)

    parsed_others: list[ParsedPep440] = []
    for raw_tag in existing_stable_tags:
        candidate = raw_tag.strip()
        if not candidate or not candidate.startswith("v"):
            continue
        try:
            parsed = parse_pep440(candidate[1:])
        except ValueError:
            continue
        if not parsed.is_prerelease:
            parsed_others.append(parsed)

    target_key = target.stable_sort_key()
    make_latest = all(target_key >= other.stable_sort_key() for other in parsed_others)
    return (False, make_latest)


def _bool_str(value: bool) -> str:
    return "true" if value else "false"


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="xoms-rs release verification and helper CLI")
    subparsers = parser.add_subparsers(dest="command", required=True)

    verify_cmd = subparsers.add_parser("verify", help="Verify version parity and tag changelog")
    verify_cmd.add_argument("--repo-root", type=Path, default=Path("."))
    verify_cmd.add_argument("--ref", default="")
    verify_cmd.add_argument("--ref-name", default="")

    prep_cmd = subparsers.add_parser(
        "prepare-release", help="Extract CHANGELOG notes and compute GitHub Release flags"
    )
    prep_cmd.add_argument("--repo-root", type=Path, default=Path("."))
    prep_cmd.add_argument("--tag", required=True)
    prep_cmd.add_argument("--repo-url", required=True)
    prep_cmd.add_argument("--existing-tags-file", type=Path, required=True)
    prep_cmd.add_argument("--notes-out", type=Path, required=True)
    prep_cmd.add_argument("--github-output", type=Path, required=True)

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entry point."""
    args = _build_parser().parse_args(list(argv) if argv is not None else None)
    try:
        if args.command == "verify":
            version = verify_repo_versions(args.repo_root, args.ref, args.ref_name)
            print(f"version verified: {version} (ref={args.ref_name or args.ref})")
            return 0

        if args.command == "prepare-release":
            if not str(args.tag).startswith("v"):
                raise ValueError(f"release tag must start with 'v': {args.tag!r}")
            version = str(args.tag)[1:]
            changelog_text = (args.repo_root / "CHANGELOG.md").read_text(encoding="utf-8")
            notes = extract_changelog_section(
                changelog_text,
                version,
                repo_url=str(args.repo_url),
                tag=str(args.tag),
            )
            args.notes_out.write_text(notes, encoding="utf-8")

            existing_tags = args.existing_tags_file.read_text(encoding="utf-8").splitlines()
            prerelease, make_latest = compute_release_channel(str(args.tag), existing_tags)
            with args.github_output.open("a", encoding="utf-8") as out:
                out.write(f"prerelease={_bool_str(prerelease)}\n")
                out.write(f"make_latest={_bool_str(make_latest)}\n")
            return 0
    except ValueError as err:
        print(f"error: {err}", file=sys.stderr)
        return 1

    return 2


if __name__ == "__main__":
    raise SystemExit(main())
