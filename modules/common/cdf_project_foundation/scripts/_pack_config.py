"""Shared path / config helpers for setup_project.py."""

import tomllib
from pathlib import Path
from typing import Literal

import yaml
from _i18n import t

MODULE_ROOT = Path(__file__).parent.parent


def _resolve_repo_root() -> Path:
    """Locate the Toolkit project root by searching up for ``cdf.toml``.

    Handles both layouts:
    - Flat   : ``<project>/modules/common/cdf_project_foundation/scripts/``
    - Org-dir: ``<project>/<org>/modules/common/cdf_project_foundation/scripts/``

    Falls back to four levels above this file when no ``cdf.toml`` is found
    (e.g. the library development repo which has no ``cdf.toml``).
    """
    for parent in Path(__file__).resolve().parents:
        if (parent / "cdf.toml").is_file():
            return parent
    # Fallback: scripts/ → cdf_project_foundation/ → common/ → modules/ → repo/
    return Path(__file__).resolve().parents[4]


REPO_ROOT = _resolve_repo_root()

KNOWN_DATA_MODEL_DIRS = (
    "isa_manufacturing_extension",
    "cfihos_oil_and_gas_extension",
    "industry_domain_extension",
)

# Fallback variant used when no data model extension is installed — the base
# Cognite Data Model (CogniteCore), always available without extra modules.
DEFAULT_DATA_MODEL_VARIANT = "cdm"

SOURCE_SYSTEM_MODULE_DIRS: tuple[str, ...] = (
    "cdf_pi_extractor",
    "cdf_sap_extractor",
    "cdf_opcua_extractor",
    "cdf_db_extractor",
    "cdf_files_extractor",
)

# Demo-pack (dp:quickstart) counterparts of SOURCE_SYSTEM_MODULE_DIRS — synthetic
# data-dump modules instead of real extractors. Used to detect which pack a project
# is set up for (see detect_pack_kind) and to find the modules whose CFIHOS instance
# space the wizard keeps in sync (see list_installed_demo_source_system_modules).
DEMO_SOURCE_SYSTEM_MODULE_DIRS: tuple[str, ...] = (
    "cdf_pi_data_dump",
    "cdf_sap_data_dump",
    "cdf_sharepoint_data_dump",
)

# dp:industry_quickstart's sample modules. Deliberately kept out of
# DEMO_SOURCE_SYSTEM_MODULE_DIRS: that pack is not shaped like the Demo pack — each of
# these ships its own per-source workflow and there is no shared cdf_ingestion. They do
# share the industry model's instance_space, so the wizard keeps that one variable in sync.
INDUSTRY_SOURCE_SYSTEM_MODULE_DIRS: tuple[str, ...] = (
    "cdf_pi_industry_data_dump",
    "cdf_sap_industry_data_dump",
    "cdf_sharepoint_industry_data_dump",
)

# "foundation": only *_extractor modules installed.
# "demo": only *_data_dump modules installed.
# "ambiguous": both kinds installed (cherry-picked mix) or neither — caller must ask.
PackKind = Literal["foundation", "demo", "ambiguous"]

# Contextualization modules whose standalone auth groups become redundant when
# cdf_foundation is present (it covers all required capabilities).
# Maps module directory name → auth file(s) to remove relative to the module root.
CONTEXTUALIZATION_REDUNDANT_AUTH: dict[str, tuple[str, ...]] = {
    "cdf_entity_matching": ("auth/entity.matching.processing.groups.Group.yaml",),
    "cdf_file_annotation": ("auth/file_annotation.Group.yaml",),
}

# Other modules (outside contextualization/) whose standalone auth groups become
# redundant when cdf_project_foundation is present.
# Maps module path (relative to modules/) → auth file(s) relative to the module root.
TOOLS_REDUNDANT_AUTH: dict[str, tuple[str, ...]] = {
    "tools/apps/qualitizer": ("auth/apps.qualitizer.Group.yaml",),
    # CFIHOS DM ships its own persona auth groups, which are redundant when
    # cdf_project_foundation persona groups are deployed.
    "datamodels/cfihos_oil_and_gas_extension": (
        "auth/admin.Group.yaml",
        "auth/dom_producer.Group.yaml",
        "auth/ingestion.Group.yaml",
        "auth/operator.Group.yaml",
    ),
    # The industry DM ships its own persona groups (and the search module a consumer
    # one); cdf_project_foundation's admin/producer/consumer groups cover the same
    # capabilities, so in a foundation project these are redundant.
    "datamodels/industry_domain_extension": (
        "auth/admin.Group.yaml",
        "auth/dom_producer.Group.yaml",
        "auth/ingestion.Group.yaml",
        "auth/operator.Group.yaml",
    ),
    "datamodels/industry_domain_extension_search": ("auth/sol_consumer.Group.yaml",),
    "datamodels/isa_manufacturing_extension": (
        "auth/admin.Group.yaml",
        "auth/dom_producer.Group.yaml",
        "auth/ingestion.Group.yaml",
        "auth/operator.Group.yaml",
    ),
    "datamodels/isa_manufacturing_extension_search": (
        "auth/admin.Group.yaml",
        "auth/sol_consumer.Group.yaml",
    ),
    # cdf_ingestion's own auth (Demo pack only) is redundant
    "common/cdf_ingestion": (
        "auth/user.Group.yaml",
        "auth/workflow.Group.yaml",
    ),
}


def get_org_dir_name(repo_root: Path | None = None) -> str | None:
    """Return default_organization_dir from cdf.toml, or None if unset/empty."""
    root = repo_root or REPO_ROOT
    toml_path = root / "cdf.toml"
    if not toml_path.exists():
        return None
    try:
        data = tomllib.loads(toml_path.read_text(encoding="utf-8"))
        default_dir = data.get("cdf", {}).get("default_organization_dir")
        if isinstance(default_dir, str):
            value = default_dir.strip()
            return value or None
    except tomllib.TOMLDecodeError as e:
        print(t("WARNING: Failed to parse TOML file {toml_path}: {e}").format(toml_path=toml_path, e=e))
    return None


def get_pack_root(repo_root: Path | None = None) -> Path:
    """Repository root, or <repo>/<org-dir> when default_organization_dir is set."""
    root = repo_root or REPO_ROOT
    org = get_org_dir_name(root)
    if org:
        return root / org
    return root


def get_data_models_dir(repo_root: Path | None = None) -> Path:
    """Path to modules/datamodels under the pack root (org-prefixed when configured)."""
    return get_pack_root(repo_root) / "modules" / "datamodels"


def get_sourcesystem_dir(repo_root: Path | None = None) -> Path:
    """Path to modules/sourcesystem under the pack root (org-prefixed when configured)."""
    return get_pack_root(repo_root) / "modules" / "sourcesystem"


def get_contextualization_dir(repo_root: Path | None = None) -> Path:
    """Path to modules/contextualization under the pack root."""
    return get_pack_root(repo_root) / "modules" / "contextualization"


def list_installed_contextualization_modules(repo_root: Path | None = None) -> list[str]:
    """Module directory names present under modules/contextualization/ that have redundant auth."""
    ctx_dir = get_contextualization_dir(repo_root)
    if not ctx_dir.is_dir():
        return []
    return [module_dir for module_dir in CONTEXTUALIZATION_REDUNDANT_AUTH if (ctx_dir / module_dir).is_dir()]


def list_installed_source_system_modules(repo_root: Path | None = None) -> list[str]:
    """Module directory names present under modules/sourcesystem/."""
    sourcesystem_dir = get_sourcesystem_dir(repo_root)
    if not sourcesystem_dir.is_dir():
        return []
    return [module_dir for module_dir in SOURCE_SYSTEM_MODULE_DIRS if (sourcesystem_dir / module_dir).is_dir()]


def list_installed_demo_source_system_modules(repo_root: Path | None = None) -> list[str]:
    """Module directory names present under modules/sourcesystem/ for the Demo pack
    (``*_data_dump`` modules). These share the CFIHOS domain-model's ``instance_space``
    rather than getting a per-module space like the Foundation extractor modules.
    """
    sourcesystem_dir = get_sourcesystem_dir(repo_root)
    if not sourcesystem_dir.is_dir():
        return []
    return [module_dir for module_dir in DEMO_SOURCE_SYSTEM_MODULE_DIRS if (sourcesystem_dir / module_dir).is_dir()]


def list_installed_industry_source_system_modules(repo_root: Path | None = None) -> list[str]:
    """Module directory names present under modules/sourcesystem/ for dp:industry_quickstart.

    These write into ``industry_domain_extension``'s ``instance_space``, so the wizard keeps
    each one in sync with the site-derived space it resolves for the model.

    Args:
        repo_root: Toolkit project root; defaults to the detected one.

    Returns:
        The installed module directory names, in ``INDUSTRY_SOURCE_SYSTEM_MODULE_DIRS`` order.
    """
    sourcesystem_dir = get_sourcesystem_dir(repo_root)
    if not sourcesystem_dir.is_dir():
        return []
    return [module_dir for module_dir in INDUSTRY_SOURCE_SYSTEM_MODULE_DIRS if (sourcesystem_dir / module_dir).is_dir()]


def list_installed_data_dump_modules(repo_root: Path | None = None) -> list[str]:
    """Every installed ``*_data_dump`` module directory under modules/sourcesystem/.

    Discovered by name rather than from ``DEMO_SOURCE_SYSTEM_MODULE_DIRS`` or
    ``INDUSTRY_SOURCE_SYSTEM_MODULE_DIRS``, which each list one pack's dumps: this one
    reports every dump installed, whichever pack it came from, so the wizard can name
    them all. Sorted, so callers print a stable order.

    Args:
        repo_root: Toolkit project root; defaults to the detected one.

    Returns:
        The module directory names, sorted.
    """
    sourcesystem_dir = get_sourcesystem_dir(repo_root)
    if not sourcesystem_dir.is_dir():
        return []
    return sorted(
        path.name for path in sourcesystem_dir.iterdir() if path.is_dir() and path.name.endswith("_data_dump")
    )


def find_env_configs(repo_root: Path | None = None) -> list[Path]:
    """
    Discover config.<env>.yaml files (CDF Toolkit order):
      1. <pack-root>/config.*.yaml
      2. <repo-root>/config.*.yaml  (when pack-root differs)
    Backup files (*.bak.*) are excluded.
    """
    root = repo_root or REPO_ROOT
    pack_root = get_pack_root(root)
    search_dirs: list[Path] = [pack_root]
    if pack_root != root:
        search_dirs.append(root)

    found: list[Path] = []
    seen: set[Path] = set()
    for search_dir in search_dirs:
        for path in sorted(search_dir.glob("config.*.yaml")):
            if ".bak." in path.name:
                continue
            resolved = path.resolve()
            if resolved not in seen:
                seen.add(resolved)
                found.append(path)
    return found


def detect_data_model_variant(data_models_dir: Path) -> str:
    """
    Detect installed data model from subdirectory names under modules/datamodels/.
    Falls back to ``DEFAULT_DATA_MODEL_VARIANT`` (base CDM) when the directory is
    missing or contains no supported extension. Raises SystemExit only when
    multiple supported extensions are found (ambiguous).
    """
    if not data_models_dir.is_dir():
        return DEFAULT_DATA_MODEL_VARIANT

    present = [name for name in KNOWN_DATA_MODEL_DIRS if (data_models_dir / name).is_dir()]
    if not present:
        return DEFAULT_DATA_MODEL_VARIANT
    if len(present) > 1:
        header = t("ERROR: Multiple data models found under {data_models_dir}: {present}").format(
            data_models_dir=data_models_dir, present=present
        )
        raise SystemExit(
            f"{header}\n"
            f"{t('  Keep only one model directory per deployment pack,')}\n"
            f"{t('  or pass --variant to select one explicitly.')}"
        )
    return present[0]


def detect_pack_kind(sourcesystem_dir: Path) -> PackKind:
    """Detect whether the installed sourcesystem modules match the Foundation pack
    (``*_extractor`` modules) or the Demo pack (``*_data_dump`` modules).

    Returns ``"ambiguous"`` when both kinds are installed (a cherry-picked mix) or
    when neither is installed — the caller should prompt the user in that case and
    default the prompt itself to Foundation.
    """
    if not sourcesystem_dir.is_dir():
        return "ambiguous"

    has_extractor = any((sourcesystem_dir / name).is_dir() for name in SOURCE_SYSTEM_MODULE_DIRS)
    has_data_dump = any((sourcesystem_dir / name).is_dir() for name in DEMO_SOURCE_SYSTEM_MODULE_DIRS)

    if has_data_dump and not has_extractor:
        return "demo"
    if has_extractor and not has_data_dump:
        return "foundation"
    return "ambiguous"


def load_yaml(path: Path) -> dict:
    try:
        return yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    except yaml.YAMLError as e:
        header = t("ERROR: Failed to parse YAML file {path}:").format(path=path)
        raise SystemExit(f"{header}\n  {e}") from e


def deep_merge(base: dict, overlay: dict) -> dict:
    """Recursively merge overlay into base (overlay wins on conflicts)."""
    result = dict(base)
    for key, value in overlay.items():
        if key in result and isinstance(result[key], dict) and isinstance(value, dict):
            result[key] = deep_merge(result[key], value)
        else:
            result[key] = value
    return result
