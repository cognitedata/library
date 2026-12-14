"""Module manifest checks for the Blueprint application module."""

from tests.registry_helpers import MODULES, load_module_spec

APP = MODULES / "tools" / "apps" / "blueprint"


def test_module_toml_matches_the_pack() -> None:
    module = load_module_spec(APP / "module.toml")

    assert module.id == "dp:blueprint:blueprint"
    assert module.package_id == "dp:blueprint"
    assert module.title == "Blueprint Application"
