"""Tests for the contents of modules/packages.toml and the module.toml files it points at."""

from tests.registry_helpers import MODULES, PACKAGES_TOML, load_mixpanel_lookup, load_module_spec, load_packages

PACKAGES = load_packages(PACKAGES_TOML)
CONTEXT_QUALITY_MODULES = ["dashboards/context_quality", "tools/apps/context_quality_dashboard"]
INDUSTRY_DOMAIN_MODULES = ["datamodels/industry_domain_extension", "datamodels/industry_domain_extension_search"]


def test_stale_modules_and_the_dashboards_pack_are_removed() -> None:
    registered = {module for package in PACKAGES.values() for module in package.modules}

    assert "dashboards" not in PACKAGES
    assert "contextualization/cdf_p_and_id_annotation" not in registered
    assert not (MODULES / "contextualization" / "cdf_p_and_id_annotation" / "module.toml").exists()
    assert not (MODULES / "dashboards" / "context_quality" / "streamlit").exists()
    assert not (MODULES / "dashboards" / "context_quality_v2" / "module.toml").exists()


def test_context_quality_package_is_cherry_pickable_and_holds_the_backend_and_the_dashboard() -> None:
    package = PACKAGES["context_quality"]

    assert package.id == "dp:context_quality"
    assert package.can_cherry_pick is True
    assert package.modules == CONTEXT_QUALITY_MODULES
    assert "tools/apps/context_quality_dashboard" not in PACKAGES["tools"].modules


def test_foundation_package_holds_the_context_quality_backend_and_the_dashboard() -> None:
    foundation = PACKAGES["foundation"]

    assert foundation.id == "dp:foundation"
    assert set(CONTEXT_QUALITY_MODULES).issubset(foundation.modules)


def test_foundation_package_offers_the_industry_domain_data_model() -> None:
    """AT-218: industry_domain_extension is a third data-model choice in the Foundation
    pack, alongside ISA and CFIHOS, and ships with its search companion."""
    foundation = PACKAGES["foundation"]

    assert set(INDUSTRY_DOMAIN_MODULES).issubset(foundation.modules)


def test_industry_domain_modules_are_named_in_their_module_toml() -> None:
    enterprise = load_module_spec(MODULES / INDUSTRY_DOMAIN_MODULES[0] / "module.toml")
    search = load_module_spec(MODULES / INDUSTRY_DOMAIN_MODULES[1] / "module.toml")

    assert (enterprise.title, enterprise.id) == (
        "Industry Domain Data Model template",
        "dp:models:industry_domain_extension",
    )
    assert (search.title, search.id) == (
        "Industry Domain Search Data Model template",
        "dp:models:industry_domain_extension_search",
    )


def test_context_quality_modules_are_named_in_their_module_toml() -> None:
    backend = load_module_spec(MODULES / CONTEXT_QUALITY_MODULES[0] / "module.toml")
    dashboard = load_module_spec(MODULES / CONTEXT_QUALITY_MODULES[1] / "module.toml")

    assert (backend.title, backend.id) == (
        "Contextualization Quality Dashboard Backend",
        "dp:context_quality:backend",
    )
    assert (dashboard.title, dashboard.id) == (
        "Contextualization Quality Dashboard App",
        "dp:context_quality:dashboard",
    )
    assert backend.package_id == dashboard.package_id == "dp:context_quality"


def test_operations_summarizer_is_a_standalone_pack() -> None:
    package = PACKAGES["operations_summarizer"]
    module = load_module_spec(MODULES / "tools" / "apps" / "operations_summarizer" / "module.toml")

    assert package.id == "dp:operations_summarizer"
    assert package.modules == ["tools/apps/operations_summarizer"]
    assert package.can_cherry_pick is False
    assert "tools/apps/operations_summarizer" not in PACKAGES["tools"].modules
    assert module.id == "dp:operations_summarizer:operations_summarizer"
    assert module.package_id == "dp:operations_summarizer"


def test_packs_with_a_single_module_are_not_cherry_pickable() -> None:
    # `tools` is an open-ended collection of accelerators, so it stays cherry-pickable with one tool today.
    offenders = [
        name
        for name, package in PACKAGES.items()
        if len(package.modules) == 1 and package.can_cherry_pick and name != "tools"
    ]

    assert offenders == []


def test_every_module_id_has_a_mixpanel_lookup_row() -> None:
    lookup = load_mixpanel_lookup()
    module_ids = [load_module_spec(module_toml).id for module_toml in sorted(MODULES.rglob("module.toml"))]

    assert lookup and module_ids, "found no mixpanel rows or no module.toml files, so the check would pass vacuously"
    assert [module_id for module_id in module_ids if module_id not in lookup] == []


def test_mixpanel_lookup_names_the_context_quality_modules_and_drops_the_removed_ones() -> None:
    lookup = load_mixpanel_lookup()

    assert lookup["dp:context_quality:backend"] == "Contextualization Quality Dashboard Backend"
    assert lookup["dp:context_quality:dashboard"] == "Contextualization Quality Dashboard App"
    removed = {"dp:contextualization:cdf_p_and_id_annotation", "dp:dashboards:context_quality"}
    assert removed.isdisjoint(lookup)


def test_root_cause_analysis_is_its_own_pack() -> None:
    package = PACKAGES["root_cause_analysis"]
    module = load_module_spec(MODULES / "tools" / "apps" / "root_cause_analysis" / "module.toml")

    assert package.id == "dp:root_cause_analysis"
    assert package.can_cherry_pick is False
    assert package.modules == ["tools/apps/root_cause_analysis"]
    assert "tools/apps/root_cause_analysis" not in PACKAGES["tools"].modules
    assert (module.title, module.id, module.package_id) == (
        "Root Cause Analysis Application",
        "dp:root_cause_analysis:root_cause_analysis",
        "dp:root_cause_analysis",
    )
