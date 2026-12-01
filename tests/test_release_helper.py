"""Tests for scripts/release_helper.py."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from types import ModuleType

import pytest


def _load_release_helper() -> ModuleType:
    helper_path = Path(__file__).resolve().parents[1] / "scripts" / "release_helper.py"
    spec = importlib.util.spec_from_file_location("release_helper", helper_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


_HELPER = _load_release_helper()


def test_extract_changelog_section_exact_match_and_doc_link_rewrite() -> None:
    changelog = (
        "# Changelog\n\n"
        "## [Unreleased]\n\n"
        "## [0.2.0rc1] - 2026-11-28\n\n"
        "- Pre-release note.\n\n"
        "## [0.2.0] - 2026-11-29\n\n"
        "- Added [ADR 0003](docs/adr/0003-journal-delivery-mode.md).\n\n"
        "## [0.2.0.post1] - 2026-11-30\n\n"
        "- Post-release note.\n"
    )
    notes = _HELPER.extract_changelog_section(
        changelog,
        "0.2.0",
        repo_url="https://github.com/enzodrovandi/xoms-rs/",
        tag="v0.2.0",
    )
    assert notes == (
        "- Added [ADR 0003]"
        "(https://github.com/enzodrovandi/xoms-rs/blob/v0.2.0/docs/adr/0003-journal-delivery-mode.md).\n"
    )


def test_extract_changelog_section_rejects_missing_or_empty() -> None:
    with pytest.raises(ValueError, match="has no"):
        _HELPER.extract_changelog_section("## [0.2.0]\n\n- Ok\n", "0.2.1")

    with pytest.raises(ValueError, match="is empty"):
        _HELPER.extract_changelog_section("## [Unreleased]\n\n## [0.2.0]\n\n", "Unreleased")


@pytest.mark.parametrize(
    ("tag", "existing", "expected"),
    [
        ("v0.2.0", ["v0.1.3", "v0.1.2"], (False, True)),
        ("v0.2.0.post1", ["v0.2.0", "v0.1.3"], (False, True)),
        ("v0.2.0.post1", ["v0.2.1", "v0.2.0"], (False, False)),
        ("v0.2.1a1", ["v0.2.0"], (True, False)),
        ("v0.2.1b2", ["v0.2.0"], (True, False)),
        ("v0.2.1rc1", ["v0.2.0"], (True, False)),
        ("v0.2.1.dev1", ["v0.2.0"], (True, False)),
        ("v0.2.1rc1.post1", ["v0.2.0"], (True, False)),
        ("v0.1.4", ["v0.2.0", "v0.1.3"], (False, False)),
        ("v0.2.0", ["v0.2.0", "v0.1.3"], (False, True)),
    ],
)
def test_compute_release_channel_pep440_variants(
    tag: str,
    existing: list[str],
    expected: tuple[bool, bool],
) -> None:
    assert _HELPER.compute_release_channel(tag, existing) == expected


def test_parse_pep440_orders_post_between_base_and_next_patch() -> None:
    base = _HELPER.parse_pep440("0.2.0")
    post1 = _HELPER.parse_pep440("0.2.0.post1")
    next_patch = _HELPER.parse_pep440("0.2.1")
    normalized = _HELPER.parse_pep440("0.2")

    assert base.release_key == normalized.release_key
    assert base.stable_sort_key() < post1.stable_sort_key() < next_patch.stable_sort_key()
    assert not post1.is_prerelease


def test_verify_repo_versions_against_repo_root() -> None:
    repo_root = Path(__file__).resolve().parents[1]
    assert _HELPER.verify_repo_versions(repo_root, "refs/heads/main", "main") == "0.2.0"
    assert _HELPER.verify_repo_versions(repo_root, "refs/tags/v0.2.0", "v0.2.0") == "0.2.0"


def test_verify_repo_versions_fails_on_mismatch_or_missing_changelog(tmp_path: Path) -> None:
    (tmp_path / "crates" / "pyxoms").mkdir(parents=True)
    (tmp_path / "pyproject.toml").write_text('[project]\nversion = "0.2.0"\n', encoding="utf-8")
    (tmp_path / "Cargo.toml").write_text(
        '[workspace.package]\nversion = "0.2.0"\n', encoding="utf-8"
    )
    (tmp_path / "crates" / "pyxoms" / "Cargo.toml").write_text(
        '[dependencies.xoms-core]\nversion = "0.1.9"\n', encoding="utf-8"
    )
    (tmp_path / "CHANGELOG.md").write_text("## [0.2.0]\n\n- Notes\n", encoding="utf-8")

    with pytest.raises(ValueError, match="version mismatch"):
        _HELPER.verify_repo_versions(tmp_path, "refs/heads/main", "main")

    (tmp_path / "crates" / "pyxoms" / "Cargo.toml").write_text(
        '[dependencies.xoms-core]\nversion = "0.2.0"\n', encoding="utf-8"
    )
    (tmp_path / "CHANGELOG.md").write_text("## [0.1.0]\n\n- Old\n", encoding="utf-8")

    with pytest.raises(ValueError, match="has no '## \\[0.2.0\\]'"):
        _HELPER.verify_repo_versions(tmp_path, "refs/tags/v0.2.0", "v0.2.0")


def test_cli_prepare_release_writes_notes_and_outputs(tmp_path: Path) -> None:
    (tmp_path / "CHANGELOG.md").write_text(
        "## [0.2.0.post1] - 2026-12-01\n\n- Link [ADR](docs/adr/0003-journal-delivery-mode.md).\n",
        encoding="utf-8",
    )
    tags_file = tmp_path / "tags.txt"
    tags_file.write_text("v0.2.0\nv0.1.3\n", encoding="utf-8")
    notes_out = tmp_path / "notes.md"
    gh_out = tmp_path / "github_output.txt"

    rc = _HELPER.main(
        [
            "prepare-release",
            "--repo-root",
            str(tmp_path),
            "--tag",
            "v0.2.0.post1",
            "--repo-url",
            "https://github.com/enzodrovandi/xoms-rs",
            "--existing-tags-file",
            str(tags_file),
            "--notes-out",
            str(notes_out),
            "--github-output",
            str(gh_out),
        ]
    )

    assert rc == 0
    assert "blob/v0.2.0.post1/docs/adr/0003-journal-delivery-mode.md" in notes_out.read_text(
        encoding="utf-8"
    )
    assert gh_out.read_text(encoding="utf-8") == "prerelease=false\nmake_latest=true\n"
