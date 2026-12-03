"""Tests for build_packages: the release archive ships packages.toml and the registered modules only."""

import sys
import zipfile
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from build_packages import create_modules_zip

MODULE_TOML = '[module]\ntitle = "Test"\nid = "dp:test:module"\npackage_id = "dp:test"\n'


def _write(path: Path, content: str = "x") -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")


def _registry(*packs: tuple[str, list[str]]) -> str:
    """Render a packages.toml with one pack per (key, module paths) pair."""
    lines = ["[library]", 'description = "Test library"', ""]
    for key, modules in packs:
        module_list = ", ".join(f'"{module}"' for module in modules)
        lines += [
            f"[packages.{key}]",
            f'id = "dp:{key}"',
            f'title = "{key}"',
            f'description = "{key} pack"',
            f"modules = [{module_list}]",
            "",
        ]
    return "\n".join(lines)


def _build(modules: Path, tmp_path: Path) -> list[str]:
    output = tmp_path / "out" / "packages.zip"
    output.parent.mkdir()
    create_modules_zip(str(output), modules_dir=modules)
    with zipfile.ZipFile(output) as archive:
        return archive.namelist()


@pytest.fixture
def modules(tmp_path: Path) -> Path:
    root = tmp_path / "modules"
    _write(root / "__init__.py")
    _write(root / "README.md")
    _write(root / "common" / "README.md")
    for module in ("common/cdf_common", "dashboards/legacy"):
        _write(root / module / "module.toml", MODULE_TOML)
        _write(root / module / "README.md")
    _write(root / "contextualization" / "no_module_toml" / "transformations" / "t.Transformation.yaml")
    return root


def test_unregistered_modules_and_root_files_are_left_out(modules: Path, tmp_path: Path) -> None:
    _write(modules / "packages.toml", _registry(("common", ["common/cdf_common"])))

    names = _build(modules, tmp_path)

    assert sorted(names) == ["common/cdf_common/README.md", "common/cdf_common/module.toml", "packages.toml"]


def test_app_install_output_and_local_env_files_are_left_out(modules: Path, tmp_path: Path) -> None:
    _write(modules / "packages.toml", _registry(("common", ["common/cdf_common"])))
    kept = "common/cdf_common/.env.template"
    _write(modules / kept)
    skipped = [
        "common/cdf_common/node_modules/pkg/index.js",
        "common/cdf_common/dist/bundle.js",
        "common/cdf_common/coverage/index.html",
        "common/cdf_common/.cognite-toolkit/cache.json",
        "common/cdf_common/.env",
        "common/cdf_common/.env.local",
    ]
    for name in skipped:
        _write(modules / name)

    names = _build(modules, tmp_path)

    assert kept in names
    assert not any(name in names for name in skipped)


def test_playwright_results_are_left_out_of_release_archive(modules: Path, tmp_path: Path) -> None:
    _write(modules / "packages.toml", _registry(("common", ["common/cdf_common"])))
    _write(modules / "common/cdf_common/playwright.config.ts")
    _write(modules / "common/cdf_common/test-results/.last-run.json")
    _write(modules / "common/cdf_common/playwright-report/data/trace.zip")

    names = _build(modules, tmp_path)

    assert "common/cdf_common/playwright.config.ts" in names
    assert "common/cdf_common/test-results/.last-run.json" not in names
    assert "common/cdf_common/playwright-report/data/trace.zip" not in names


def test_every_file_of_a_registered_module_is_kept(modules: Path, tmp_path: Path) -> None:
    _write(modules / "packages.toml", _registry(("common", ["common/cdf_common"])))
    kept = [
        "common/cdf_common/default.config.yaml",
        "common/cdf_common/functions/fn_a/handler.py",
        "common/cdf_common/functions/fn_a/tests/test_handler.py",
        "common/cdf_common/data/sample.csv",
        "common/cdf_common/.hidden",
    ]
    for name in kept:
        _write(modules / name)
    _write(modules / "common/cdf_common/functions/fn_a/__pycache__/handler.pyc")

    names = _build(modules, tmp_path)

    assert set(kept) <= set(names)
    assert not any("__pycache__" in name for name in names)


def test_a_module_listed_in_two_packs_is_added_once(modules: Path, tmp_path: Path) -> None:
    _write(
        modules / "packages.toml",
        _registry(("common", ["common/cdf_common"]), ("other", ["common/cdf_common", "dashboards/legacy"])),
    )

    names = _build(modules, tmp_path)

    assert len(names) == len(set(names))
    assert "dashboards/legacy/module.toml" in names


def test_extra_resources_outside_registered_modules_are_kept(modules: Path, tmp_path: Path) -> None:
    _write(modules / "packages.toml", _registry(("common", ["common/cdf_common"])))
    _write(modules / "shared" / "one.DataSet.yaml")
    _write(modules / "shared" / "folder" / "two.yaml")
    _write(
        modules / "common/cdf_common/module.toml",
        '[[extra_resources]]\nlocation = "shared/one.DataSet.yaml"\n\n'
        '[[extra_resources]]\nlocation = "shared/folder"\n',
    )

    names = _build(modules, tmp_path)

    assert {"shared/one.DataSet.yaml", "shared/folder/two.yaml"} <= set(names)
    assert "shared/README.md" not in names


def test_the_files_of_a_module_are_added_in_sorted_order(modules: Path, tmp_path: Path) -> None:
    _write(modules / "packages.toml", _registry(("common", ["common/cdf_common"])))
    for name in ("z.yaml", "b/two.yaml", "a.yaml", "b/one.yaml"):
        _write(modules / "common/cdf_common" / name)

    names = _build(modules, tmp_path)

    # Sorted per folder: a folder's own files first, then its subfolders.
    assert [name.removeprefix("common/cdf_common/") for name in names if name.startswith("common/cdf_common/")] == [
        "README.md",
        "a.yaml",
        "module.toml",
        "z.yaml",
        "b/one.yaml",
        "b/two.yaml",
    ]


@pytest.mark.parametrize(
    "extra_resource",
    [
        'path = "shared/one.DataSet.yaml"',
        'location = "common/../shared/one.DataSet.yaml"',
        'location = "/etc/hosts"',
        'location = "."',
    ],
    ids=["no-location", "parent-dir", "absolute", "modules-root"],
)
def test_malformed_or_escaping_extra_resources_fail_the_build(
    modules: Path, tmp_path: Path, extra_resource: str
) -> None:
    _write(modules / "packages.toml", _registry(("common", ["common/cdf_common"])))
    _write(modules / "shared" / "one.DataSet.yaml")
    _write(modules / "common/cdf_common/module.toml", f"[[extra_resources]]\n{extra_resource}\n")
    output = tmp_path / "packages.zip"

    with pytest.raises(SystemExit) as exit_info:
        create_modules_zip(str(output), modules_dir=modules)

    assert exit_info.value.code == 1
    assert not output.exists()


def test_a_failure_while_writing_leaves_no_partial_zip(modules: Path, tmp_path: Path) -> None:
    _write(modules / "packages.toml", _registry(("common", ["common/cdf_common"])))
    (modules / "common/cdf_common/broken.txt").symlink_to("does_not_exist.txt")
    output = tmp_path / "packages.zip"

    with pytest.raises(SystemExit) as exit_info:
        create_modules_zip(str(output), modules_dir=modules)

    assert exit_info.value.code == 1
    assert not output.exists()


def test_a_failed_collect_keeps_an_earlier_zip(modules: Path, tmp_path: Path) -> None:
    output = tmp_path / "packages.zip"
    output.write_bytes(b"earlier build")

    with pytest.raises(SystemExit) as exit_info:
        create_modules_zip(str(output), modules_dir=modules)  # no packages.toml

    assert exit_info.value.code == 1
    assert output.read_bytes() == b"earlier build"


def test_a_symlinked_folder_inside_a_module_fails_the_build(modules: Path, tmp_path: Path) -> None:
    _write(modules / "packages.toml", _registry(("common", ["common/cdf_common"])))
    _write(modules / "common/cdf_common/real/one.yaml")
    (modules / "common/cdf_common/linked").symlink_to("real", target_is_directory=True)
    output = tmp_path / "packages.zip"

    with pytest.raises(SystemExit) as exit_info:
        create_modules_zip(str(output), modules_dir=modules)

    assert exit_info.value.code == 1
    assert not output.exists()


def test_a_symlinked_modules_folder_still_builds(modules: Path, tmp_path: Path) -> None:
    _write(modules / "packages.toml", _registry(("common", ["common/cdf_common"])))
    linked = tmp_path / "linked_modules"
    linked.symlink_to(modules, target_is_directory=True)

    names = _build(linked, tmp_path)

    assert "common/cdf_common/module.toml" in names


def test_a_registered_module_outside_the_modules_folder_fails_the_build(modules: Path, tmp_path: Path) -> None:
    _write(tmp_path / "outside" / "module.toml", MODULE_TOML)
    _write(modules / "packages.toml", _registry(("common", ["../outside"])))
    output = tmp_path / "packages.zip"

    with pytest.raises(SystemExit) as exit_info:
        create_modules_zip(str(output), modules_dir=modules)

    assert exit_info.value.code == 1
    assert not output.exists()


def test_a_symlink_to_a_file_outside_the_modules_folder_fails_the_build(modules: Path, tmp_path: Path) -> None:
    _write(modules / "packages.toml", _registry(("common", ["common/cdf_common"])))
    _write(tmp_path / "secret.txt")
    (modules / "common/cdf_common/linked.txt").symlink_to(tmp_path / "secret.txt")
    output = tmp_path / "packages.zip"

    with pytest.raises(SystemExit) as exit_info:
        create_modules_zip(str(output), modules_dir=modules)

    assert exit_info.value.code == 1
    assert not output.exists()


def test_a_symlink_inside_the_modules_folder_is_kept(modules: Path, tmp_path: Path) -> None:
    _write(modules / "packages.toml", _registry(("common", ["common/cdf_common"])))
    (modules / "common/cdf_common/CLAUDE.md").symlink_to("README.md")

    names = _build(modules, tmp_path)

    assert {"common/cdf_common/CLAUDE.md", "common/cdf_common/README.md"} <= set(names)


def test_a_missing_registered_module_fails_the_build(modules: Path, tmp_path: Path) -> None:
    _write(modules / "packages.toml", _registry(("common", ["common/cdf_common", "common/does_not_exist"])))
    output = tmp_path / "packages.zip"

    with pytest.raises(SystemExit) as exit_info:
        create_modules_zip(str(output), modules_dir=modules)

    assert exit_info.value.code == 1
    assert not output.exists()


def test_a_missing_packages_toml_fails_the_build(modules: Path, tmp_path: Path) -> None:
    output = tmp_path / "packages.zip"

    with pytest.raises(SystemExit) as exit_info:
        create_modules_zip(str(output), modules_dir=modules)

    assert exit_info.value.code == 1
    assert not output.exists()
