#!/usr/bin/env python3
"""
Release script to create a zip archive of the registered modules.
Designed to run on merge to main branch and create GitHub releases.

The archive holds `packages.toml` and, whole, every module that `packages.toml` lists, plus the shared
files those modules reference through `extra_resources`. That is all `cdf modules init` reads from it:
unregistered modules and loose files such as `modules/__init__.py` or `modules/README.md` are left out.
"""

import os
import sys
import tomllib
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Self

from validate_packages import parse_packages_registry

PACKAGES_FILE = "packages.toml"
SKIPPED_DIRS = {"__pycache__", ".pytest_cache", ".git"}


@dataclass(frozen=True)
class ModuleManifest:
    """The part of a module's `module.toml` that the build needs."""

    extra_resource_locations: tuple[str, ...]

    @classmethod
    def load(cls, module_toml: Path) -> Self:
        """Parse a `module.toml`.

        Args:
            module_toml: Path to the module's `module.toml`.

        Returns:
            The manifest; its `extra_resource_locations` are relative to the modules folder.

        Raises:
            ValueError: If `extra_resources` is not a list of tables with a string `location`.
        """
        with open(module_toml, "rb") as f:
            entries = tomllib.load(f).get("extra_resources", [])
        if not isinstance(entries, list):
            raise ValueError(f"{module_toml}: extra_resources must be a list")
        locations: list[str] = []
        for entry in entries:
            location = entry.get("location") if isinstance(entry, dict) else None
            if not isinstance(location, str) or not location:
                raise ValueError(f"{module_toml}: every extra_resources entry needs a string location")
            locations.append(location)
        return cls(extra_resource_locations=tuple(locations))


def _path_inside(root: Path, relative: str, what: str) -> Path:
    """Join a path read from the registry or a module.toml to `root`, rejecting any path that leaves it.

    Args:
        root: The modules folder.
        relative: The path as written in `packages.toml` or `module.toml`.
        what: What the path is, for the error message.

    Returns:
        `root / relative`.

    Raises:
        ValueError: If the path has a root or drive (`/x`, `C:x`), contains `..`, is `root` itself (`.`), or
            resolves outside `root` (for example through a symlink).
    """
    relative_path = Path(relative)
    path = root / relative_path
    resolved, resolved_root = path.resolve(), root.resolve()
    if (
        relative_path.anchor
        or ".." in relative_path.parts
        or resolved == resolved_root
        or not resolved.is_relative_to(resolved_root)
    ):
        raise ValueError(f"{what} '{relative}' must point to something inside {root}")
    return path


def _walk_files(directory: Path) -> list[Path]:
    """List every file below a directory in sorted order, skipping Python/git cache folders.

    Like `os.walk`, it does not descend into symlinked folders; symlinked files are listed.
    """
    found: list[Path] = []
    for root, dirs, files in os.walk(directory):
        dirs[:] = sorted(d for d in dirs if d not in SKIPPED_DIRS)
        found.extend(Path(root) / file for file in sorted(files))
    return found


def collect_archive_files(modules_dir: Path) -> list[Path]:
    """Collect the files that go into the archive, in a stable order and without duplicates.

    Args:
        modules_dir: The folder that holds `packages.toml` and the module folders.

    Returns:
        File paths below `modules_dir`: `packages.toml`, every file of each registered
        module and the files its `extra_resources` point to.

    Raises:
        ValueError: If `packages.toml` is not a valid registry, a `module.toml` has malformed `extra_resources`, or a
            module path, extra resource or file (through a symlink) points outside `modules_dir`.
        FileNotFoundError: If `packages.toml`, a registered module or an extra resource does not exist.
        tomllib.TOMLDecodeError: If `packages.toml` or a `module.toml` is not valid TOML.
    """
    packages_file = modules_dir / PACKAGES_FILE
    with open(packages_file, "rb") as f:
        registry = parse_packages_registry(tomllib.load(f))
    if registry is None:
        raise ValueError(f"{packages_file} is not a valid registry")

    files: dict[Path, None] = {packages_file: None}
    module_paths = dict.fromkeys(path for package in registry.packages.values() for path in package.modules)
    for module_path in module_paths:
        module_dir = _path_inside(modules_dir, module_path, "Registered module")
        if not (module_dir / "module.toml").is_file():
            raise FileNotFoundError(f"Registered module '{module_path}' has no module.toml at {module_dir}")
        files.update(dict.fromkeys(_walk_files(module_dir)))
        for location in ModuleManifest.load(module_dir / "module.toml").extra_resource_locations:
            extra = _path_inside(modules_dir, location, f"Extra resource of module '{module_path}'")
            if extra.is_dir():
                files.update(dict.fromkeys(_walk_files(extra)))
            elif extra.is_file():
                files[extra] = None
            else:
                raise FileNotFoundError(f"Extra resource '{location}' of module '{module_path}' does not exist")

    root = modules_dir.resolve()
    for file in files:
        if not file.resolve().is_relative_to(root):
            raise ValueError(f"'{file}' is a symlink to a file outside {modules_dir}")
    return list(files)


def create_modules_zip(output_name: str | None = None, modules_dir: Path = Path("modules")) -> str:
    """
    Create a zip archive of the registered modules (see the module docstring).

    Args:
        output_name: Optional custom name for the zip file (defaults to 'packages.zip')
        modules_dir: The folder that holds packages.toml and the module folders

    Returns:
        Path to the created zip file
    """
    # Check if modules directory exists
    if not modules_dir.exists():
        print(f"ERROR: {modules_dir} directory not found")
        sys.exit(1)

    # Use canonical name 'packages.zip' if no custom name provided
    if output_name is None:
        output_name = "packages.zip"

    # Ensure .zip extension
    if not output_name.endswith(".zip"):
        output_name += ".zip"

    output_path = Path(output_name)

    print(f"Creating zip archive: {output_path}")
    print(f"Source directory: {modules_dir}")

    try:
        files = collect_archive_files(modules_dir)
        with zipfile.ZipFile(output_path, "w", zipfile.ZIP_DEFLATED) as zipf:
            for file_path in files:
                # Calculate relative path for the zip (relative to modules directory)
                arcname = file_path.relative_to(modules_dir).as_posix()

                print(f"  Adding: {arcname}")
                zipf.write(file_path, arcname)

        file_size = output_path.stat().st_size
        file_size_mb = file_size / (1024 * 1024)

        print(f"\n✅ Successfully created: {output_path}")
        print(f"📦 File size: {file_size_mb:.2f} MB ({file_size:,} bytes)")
        print(f"📁 Source: {modules_dir}")

        return str(output_path)

    except (OSError, ValueError, tomllib.TOMLDecodeError) as e:
        output_path.unlink(missing_ok=True)  # never leave a partial archive behind
        print(f"ERROR: Failed to create zip file: {e}")
        sys.exit(1)


def main() -> str:
    """Main function."""
    print("🚀 Starting modules build process...")
    print(f"📂 Current working directory: {Path.cwd()}")

    # Create the zip file
    zip_path = create_modules_zip()

    print("\n🎉 Build completed successfully!")
    print(f"📦 Output file: {zip_path}")

    return zip_path


if __name__ == "__main__":
    main()
