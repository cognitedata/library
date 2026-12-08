#!/usr/bin/env python3
"""
Validation script for packages.toml file.
Checks structure and validates that all module paths exist.
Assumes "modules" as the base folder where packages.toml is located.
"""

import os
import re
import sys
import tomllib
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Self


@dataclass(frozen=True)
class ModuleManifest:
    """The `extra_resources` part of a module's `module.toml`."""

    extra_resource_locations: tuple[str, ...]

    @classmethod
    def from_dict(cls, data: dict[str, object], module_toml: Path) -> Self:
        """Parse the `extra_resources` of an already loaded `module.toml`.

        Args:
            data: The loaded `module.toml`.
            module_toml: Path to the file, for the error message.

        Returns:
            The manifest; its `extra_resource_locations` are relative to the modules folder.

        Raises:
            ValueError: If `extra_resources` is not a list of tables with a string `location`.
        """
        entries = data.get("extra_resources", [])
        if not isinstance(entries, list):
            raise ValueError(f"{module_toml}: extra_resources must be a list")
        locations: list[str] = []
        for entry in entries:
            location = entry.get("location") if isinstance(entry, dict) else None
            if not isinstance(location, str) or not location:
                raise ValueError(f"{module_toml}: every extra_resources entry needs a string location")
            locations.append(location)
        return cls(extra_resource_locations=tuple(locations))

    @classmethod
    def load(cls, module_toml: Path) -> Self:
        """Read and parse a `module.toml` (see `from_dict`)."""
        with open(module_toml, "rb") as f:
            return cls.from_dict(tomllib.load(f), module_toml)


def path_inside(root: Path, relative: str, what: str) -> Path:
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


@dataclass(frozen=True)
class PackageSpec:
    """One deployment pack entry from packages.toml."""

    id: str
    title: str
    description: str
    modules: list[str]


@dataclass(frozen=True)
class PackagesRegistry:
    """Parsed packages.toml registry."""

    description: str
    packages: dict[str, PackageSpec]


def _require_non_empty_str(data: dict[str, object], key: str, context: str) -> str | None:
    value = data.get(key)
    if not isinstance(value, str) or not value.strip():
        print(f"ERROR: {context} missing or invalid '{key}' field")
        return None
    return value


def parse_packages_registry(data: dict[str, object]) -> PackagesRegistry | None:
    """Parse and validate the top-level packages.toml shape."""
    library_raw = data.get("library")
    if not isinstance(library_raw, dict):
        print("ERROR: Missing [library] header")
        return None

    description = _require_non_empty_str(library_raw, "description", "[library] section")
    if description is None:
        return None

    packages_raw = data.get("packages")
    if not isinstance(packages_raw, dict) or not packages_raw:
        print("ERROR: Missing or empty [packages] section")
        return None

    packages: dict[str, PackageSpec] = {}
    for package_name, package_data in packages_raw.items():
        if not isinstance(package_data, dict):
            print(f"ERROR: Package '{package_name}' must be a table")
            return None

        package_id = _require_non_empty_str(package_data, "id", f"Package '{package_name}'")
        title = _require_non_empty_str(package_data, "title", f"Package '{package_name}'")
        package_description = _require_non_empty_str(package_data, "description", f"Package '{package_name}'")
        if package_id is None or title is None or package_description is None:
            return None

        modules_raw = package_data.get("modules")
        if not isinstance(modules_raw, list) or not modules_raw:
            print(f"ERROR: Package '{package_name}' modules must be a non-empty list")
            return None

        modules: list[str] = []
        for module_path in modules_raw:
            if not isinstance(module_path, str) or not module_path.strip():
                print(f"ERROR: Package '{package_name}' module path must be a non-empty string")
                return None
            modules.append(module_path)

        packages[package_name] = PackageSpec(
            id=package_id,
            title=title,
            description=package_description,
            modules=modules,
        )

    return PackagesRegistry(description=description, packages=packages)


def validate_module_paths(
    package_name: str,
    modules: list[str],
    base_path: str = "modules",
) -> bool:
    """Validate that all module paths exist in the filesystem."""
    base_path_obj = Path(base_path)

    if not base_path_obj.exists():
        print(f"ERROR: Base path '{base_path}' does not exist")
        return False

    for module_path in modules:
        try:
            full_path = path_inside(base_path_obj, module_path, f"Package '{package_name}' module path")
        except ValueError as e:
            print(f"ERROR: {e}")
            return False
        if not full_path.exists():
            print(f"ERROR: Package '{package_name}' module path '{module_path}' does not exist at '{full_path}'")
            return False

        module_toml = full_path / "module.toml"
        if not module_toml.exists():
            print(
                f"ERROR: Package '{package_name}' module path '{module_path}' does not have a module.toml file and is not a valid module"
            )
            return False

        with open(module_toml, "rb") as f:
            module_data = tomllib.load(f)

        module_raw = module_data.get("module")
        if not isinstance(module_raw, dict):
            print(f"ERROR: Package '{package_name}' module path '{module_path}' is missing a [module] table")
            return False

        required_fields = {"id", "package_id", "title"}
        missing_fields = required_fields - set(module_raw.keys())
        if missing_fields:
            print(
                f"ERROR: Package '{package_name}' module path '{module_path}' does not have the following required fields: {missing_fields}"
            )
            return False

        try:
            locations = ModuleManifest.from_dict(module_data, module_toml).extra_resource_locations
            resource_paths = [
                path_inside(base_path_obj, location, f"Extra resource of module '{module_path}'")
                for location in locations
            ]
        except ValueError as e:
            print(f"ERROR: Package '{package_name}': {e}")
            return False

        for resource_path in resource_paths:
            if not resource_path.exists():
                print(
                    f"ERROR: Package '{package_name}' module '{module_path}' refers to a non-existent file: {resource_path}"
                )
                return False

        print(f"OK: Module '{module_path}' validated successfully")

    return True


def _package_id_prefix(package_id: str) -> str:
    """Return required module id prefix dp:<pack>: from a package_id."""
    short = package_id.removeprefix("dp:")
    return f"dp:{short}:"


def _allowed_id_prefixes_for_module(
    module_rel_path: str,
    package_id: str,
    packages: dict[str, PackageSpec],
) -> set[str]:
    """Prefixes allowed for a module id (primary pack + any pack that lists the module)."""
    prefixes = {_package_id_prefix(package_id)}
    for package_spec in packages.values():
        if module_rel_path in package_spec.modules:
            prefixes.add(_package_id_prefix(package_spec.id))
    return prefixes


def validate_module_id_prefixes(
    base_path: str = "modules",
    packages: dict[str, PackageSpec] | None = None,
) -> bool:
    """Ensure each module id uses dp:<pack>:<slug> for an allowed pack prefix."""
    base_path_obj = Path(base_path)
    mismatches: list[tuple[str, str, set[str]]] = []

    for module_toml in sorted(base_path_obj.rglob("module.toml")):
        with open(module_toml, "rb") as f:
            module_data = tomllib.load(f)
        module_raw = module_data.get("module")
        if not isinstance(module_raw, dict):
            continue
        module_id = module_raw.get("id")
        package_id = module_raw.get("package_id")
        if not isinstance(module_id, str) or not isinstance(package_id, str):
            continue
        if not module_id or not package_id:
            continue
        if not module_id.startswith("dp:") or module_id.count(":") < 2:
            rel_path = module_toml.relative_to(base_path_obj).as_posix()
            mismatches.append((rel_path, module_id, set()))
            continue
        rel_path = module_toml.parent.relative_to(base_path_obj).as_posix()
        allowed = (
            _allowed_id_prefixes_for_module(rel_path, package_id, packages)
            if packages
            else {_package_id_prefix(package_id)}
        )
        if not any(module_id.startswith(prefix) for prefix in allowed):
            mismatches.append((rel_path, module_id, allowed))

    if mismatches:
        print("\nERROR: Module id prefix is not allowed for this module:")
        for rel_path, module_id, allowed in mismatches:
            if not allowed:
                print(f"  {rel_path}: id={module_id!r} (expected dp:<pack>:<slug>)")
            else:
                allowed_str = ", ".join(sorted(allowed))
                print(f"  {rel_path}: id={module_id!r} (allowed prefixes: {allowed_str})")
        return False

    print("\nOK: All module ids use an allowed dp:<pack>: prefix")
    return True


def validate_unique_module_ids(base_path: str = "modules") -> bool:
    """Ensure every module.toml under modules/ has a unique `id`.

    Different modules sharing the same id breaks Toolkit's cherry-pick UX
    and any downstream telemetry keyed on the id.
    """
    base_path_obj = Path(base_path)
    ids_by_path: dict[str, str] = {}
    duplicates: defaultdict[str, list[str]] = defaultdict(list)

    for module_toml in sorted(base_path_obj.rglob("module.toml")):
        with open(module_toml, "rb") as f:
            module_data = tomllib.load(f)
        module_raw = module_data.get("module")
        if not isinstance(module_raw, dict):
            continue
        module_id = module_raw.get("id")
        if not isinstance(module_id, str) or not module_id:
            continue
        rel_path = module_toml.relative_to(base_path_obj).as_posix()
        if module_id in ids_by_path:
            duplicates[module_id].append(ids_by_path[module_id])
            duplicates[module_id].append(rel_path)
        else:
            ids_by_path[module_id] = rel_path

    if duplicates:
        print("\nERROR: Duplicate module ids detected:")
        for module_id, paths in duplicates.items():
            unique_paths = sorted(set(paths))
            print(f"  id = {module_id!r} used by:")
            for path in unique_paths:
                print(f"    - {path}")
        return False

    print(f"\nOK: All {len(ids_by_path)} module ids are unique")
    return True


@dataclass(frozen=True)
class RawDatabaseGap:
    """A RAW table dbName with no matching Database.yaml in the same module."""

    module_path: str
    db_name: str
    table_files: tuple[str, ...]


_DB_NAME_PATTERN = re.compile(r'^\s*-?\s*dbName:\s*["\']?(.+?)["\']?\s*(?:#.*)?$', re.MULTILINE)


def _extract_db_names(path: Path) -> list[str]:
    """Extract dbName values from a *.Table.yaml or *.Database.yaml file.

    Uses a regex instead of a YAML parser because dbName is frequently a
    templated Jinja expression (for example ``{{ location }}``), which PyYAML's
    safe loader cannot parse as a plain string.
    """
    return [match.strip() for match in _DB_NAME_PATTERN.findall(path.read_text(encoding="utf-8"))]


def find_raw_database_gaps(base_path: str = "modules") -> list[RawDatabaseGap]:
    """Find RAW tables whose dbName has no matching Database.yaml in the same module.

    Every module with a raw/ directory must be independently deployable: any
    dbName referenced by a *.Table.yaml file must have a matching
    *.Database.yaml file within the same module, not merely somewhere else in
    the repo. The Cognite Toolkit only creates RAW databases from
    *.Database.yaml files, and RAW tables depend on their RAW database, so a
    module deployed on its own without that file fails at `cdf deploy` with a
    "DB not found" error -- even if a different, unrelated module happens to
    declare a database with the same name.
    """
    gaps: list[RawDatabaseGap] = []
    for raw_dir in sorted(Path(base_path).glob("**/raw")):
        module_path = raw_dir.parent.relative_to(Path(base_path)).as_posix()

        declared_db_names: set[str] = set()
        referenced_by: defaultdict[str, list[str]] = defaultdict(list)
        for file_path in sorted(raw_dir.iterdir()):
            if not file_path.is_file():
                continue
            # Match the Cognite Toolkit's own file matching: any casing, .yaml or .yml.
            name_lower = file_path.name.lower()
            if name_lower.endswith((".database.yaml", ".database.yml")):
                declared_db_names.update(_extract_db_names(file_path))
            elif name_lower.endswith((".table.yaml", ".table.yml")):
                for db_name in _extract_db_names(file_path):
                    referenced_by[db_name].append(file_path.name)

        for db_name, table_files in sorted(referenced_by.items()):
            if db_name not in declared_db_names:
                gaps.append(
                    RawDatabaseGap(
                        module_path=module_path,
                        db_name=db_name,
                        table_files=tuple(sorted(table_files)),
                    )
                )

    return gaps


def validate_raw_databases(base_path: str = "modules") -> bool:
    """Ensure every module with a raw/ directory can create its own RAW databases."""
    gaps = find_raw_database_gaps(base_path)
    if gaps:
        print("\nERROR: RAW table(s) reference a database with no matching Database.yaml in the same module:")
        for gap in gaps:
            table_files = ", ".join(gap.table_files)
            print(
                f"  {gap.module_path}: dbName={gap.db_name!r} referenced by [{table_files}] "
                "has no matching <name>.Database.yaml in this module's raw/ directory"
            )
        return False

    print("\nOK: All RAW tables have a matching Database.yaml in their own module")
    return True


def main() -> None:
    """Main validation function."""
    packages_file = "modules/packages.toml"

    if not os.path.exists(packages_file):
        print(f"ERROR: {packages_file} not found")
        sys.exit(1)

    try:
        with open(packages_file, "rb") as f:
            data = tomllib.load(f)

        print(f"OK: Successfully parsed {packages_file}")

        registry = parse_packages_registry(data)
        if registry is None:
            sys.exit(1)

        print("OK: [library] header validation passed")
        print(f"OK: Found {len(registry.packages)} packages")

        for package_name, package_spec in registry.packages.items():
            print(f"\nValidating package: {package_name}")
            print(f"OK: Package '{package_name}' structure validation passed")

            if not validate_module_paths(package_name, package_spec.modules, "modules"):
                sys.exit(1)

        if not validate_module_id_prefixes("modules", registry.packages):
            sys.exit(1)

        if not validate_unique_module_ids("modules"):
            sys.exit(1)

        if not validate_raw_databases("modules"):
            sys.exit(1)

        print(f"\nAll validation checks passed! {len(registry.packages)} packages validated successfully.")

    except tomllib.TOMLDecodeError as e:
        print(f"ERROR: Invalid TOML format: {e}")
        sys.exit(1)
    except OSError as e:
        print(f"ERROR: Unexpected error: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
