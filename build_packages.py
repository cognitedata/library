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
from pathlib import Path

from validate_packages import ModuleManifest, parse_packages_registry, path_inside

PACKAGES_FILE = "packages.toml"
SKIPPED_DIRS = {
    "__pycache__",
    ".pytest_cache",
    ".git",
    "node_modules",
    "dist",
    "coverage",
    "playwright-report",
    "test-results",
    ".cognite-toolkit",
}


def _is_local_env_file(name: str) -> bool:
    """Return whether a file name is a local env file that must stay out of the release archive.

    Args:
        name: The file name, not a path.

    Returns:
        True for `.env` and `.env.*` other than `.env.template`.
    """
    return name == ".env" or (name.startswith(".env.") and name != ".env.template")


def _walk_files(directory: Path) -> list[Path]:
    """List files in sorted order, skipping caches, app install/test output, and local env files.

    Symlinked files are listed.

    Raises:
        ValueError: If a folder below `directory` is a symlink; its files would otherwise be skipped silently.
    """
    found: list[Path] = []
    for root, dirs, files in os.walk(directory):
        dirs[:] = sorted(d for d in dirs if d not in SKIPPED_DIRS)
        linked = [Path(root) / d for d in dirs if (Path(root) / d).is_symlink()]
        if linked:
            raise ValueError(f"'{linked[0]}' is a symlinked folder; replace it with a real folder")
        found.extend(Path(root) / file for file in sorted(files) if not _is_local_env_file(file))
    return found


def collect_archive_files(modules_dir: Path) -> list[Path]:
    """Collect the files that go into the archive, in a stable order and without duplicates.

    Args:
        modules_dir: The folder that holds `packages.toml` and the module folders.

    Returns:
        File paths below `modules_dir`: `packages.toml`, every file of each registered
        module and the files its `extra_resources` point to.

    Raises:
        ValueError: If `packages.toml` is not a valid registry, a `module.toml` has malformed `extra_resources`, a
            module path, extra resource or file (through a symlink) points outside `modules_dir`, or a module holds
            a symlinked folder.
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
        module_dir = path_inside(modules_dir, module_path, "Registered module")
        if not (module_dir / "module.toml").is_file():
            raise FileNotFoundError(f"Registered module '{module_path}' has no module.toml at {module_dir}")
        files.update(dict.fromkeys(_walk_files(module_dir)))
        for location in ModuleManifest.load(module_dir / "module.toml").extra_resource_locations:
            extra = path_inside(modules_dir, location, f"Extra resource of module '{module_path}'")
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

    # Collect before opening the output, so a bad registry never touches an earlier archive.
    try:
        files = collect_archive_files(modules_dir)
    except (OSError, ValueError, tomllib.TOMLDecodeError) as e:
        print(f"ERROR: Failed to collect the archive files: {e}")
        sys.exit(1)

    try:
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

    except OSError as e:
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
