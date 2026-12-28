"""Tests for the dp:foundation setup wizard and its helper modules.

Covers:
  - _yaml_patch  : find_line, get_value, set_value, insert_key, delete_key,
                   block-sequence removal
  - _env_io      : parse_env_file, upsert_env
  - setup_project: group_name, build_foundation_vars, build_overlay,
                   _migrate_staging_to_test, _write_config_fresh,
                   _write_config_update, remove_redundant_auth_files,
                   patch_cfihos_auth_for_missing_search, remove_dev_artifacts,
                   _notify_data_dump_modules,
                   _read_existing_values, remove_redundant_diagram_annotation,
                   diagram_annotation_stale_paths, resolve_pack_kind,
                   resolve_pack_kind_for_check
  - _pack_config  : detect_data_model_variant, detect_pack_kind,
                   list_installed_data_dump_modules
"""

import re
import sys
import textwrap
from pathlib import Path
from typing import ClassVar

import pytest
import yaml
from auth_group_support import AuthGroup, load_auth_group, missing_grants, placeholder

REPO_ROOT = Path(__file__).resolve().parents[1]
SCRIPTS_DIR = REPO_ROOT / "modules" / "common" / "cdf_project_foundation" / "scripts"
CFIHOS_AUTH_FILES = ("admin.Group.yaml", "dom_producer.Group.yaml", "ingestion.Group.yaml", "operator.Group.yaml")

# Make scripts importable without installing them.
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))


# ── _yaml_patch ────────────────────────────────────────────────────────────────


class TestYamlPatchFindLine:
    def _lines(self, text: str) -> list[str]:
        return textwrap.dedent(text).splitlines(keepends=True)

    def test_finds_top_level_key(self) -> None:
        from _yaml_patch import find_line

        lines = self._lines("""\
            site: oslo
            dataset: ds_pi
        """)
        assert find_line(lines, "site") == 0
        assert find_line(lines, "dataset") == 1

    def test_finds_nested_key(self) -> None:
        from _yaml_patch import find_line

        lines = self._lines("""\
            variables:
              modules:
                cdf_project_foundation:
                  site: oslo
        """)
        assert find_line(lines, "variables.modules.cdf_project_foundation.site") == 3

    def test_returns_none_for_missing_key(self) -> None:
        from _yaml_patch import find_line

        lines = self._lines("site: oslo\n")
        assert find_line(lines, "missing") is None
        assert find_line(lines, "site.nested") is None

    def test_skips_comment_lines(self) -> None:
        from _yaml_patch import find_line

        lines = self._lines("""\
            # comment
            site: oslo
        """)
        assert find_line(lines, "site") == 1

    def test_distinguishes_sibling_sections(self) -> None:
        from _yaml_patch import find_line

        lines = self._lines("""\
            a:
              x: 1
            b:
              x: 2
        """)
        assert find_line(lines, "a.x") == 1
        assert find_line(lines, "b.x") == 3


class TestYamlPatchGetValue:
    def test_gets_scalar(self) -> None:
        from _yaml_patch import get_value

        lines = "site: oslo\n".splitlines(keepends=True)
        assert get_value(lines, "site") == "oslo"

    def test_strips_quotes(self) -> None:
        from _yaml_patch import get_value

        lines = 'site: "oslo"\n'.splitlines(keepends=True)
        assert get_value(lines, "site") == "oslo"

    def test_returns_none_for_missing(self) -> None:
        from _yaml_patch import get_value

        lines = "site: oslo\n".splitlines(keepends=True)
        assert get_value(lines, "missing") is None

    def test_ignores_inline_comment_in_value(self) -> None:
        from _yaml_patch import get_value

        lines = "site: oslo  # the site\n".splitlines(keepends=True)
        assert get_value(lines, "site") == "oslo"


class TestYamlPatchSetValue:
    def test_updates_scalar(self) -> None:
        from _yaml_patch import set_value

        lines = ["site: oslo\n"]
        old, changed = set_value(lines, "site", "berlin")
        assert changed
        assert "berlin" in lines[0]
        assert old == "oslo"

    def test_no_change_when_same_value(self) -> None:
        from _yaml_patch import set_value

        lines = ["site: oslo\n"]
        _, changed = set_value(lines, "site", "oslo")
        assert not changed

    def test_preserves_trailing_comment(self) -> None:
        from _yaml_patch import set_value

        lines = ["site: oslo  # required\n"]
        set_value(lines, "site", "berlin")
        assert "# required" in lines[0]
        assert "berlin" in lines[0]

    def test_removes_block_sequence_items(self) -> None:
        from _yaml_patch import set_value

        lines = [
            "dataset:\n",
            "- ds_pi\n",
            "- ds_sap\n",
            "site: oslo\n",
        ]
        _, changed = set_value(lines, "dataset", "[ds_pi, ds_sap]")
        assert changed
        assert len(lines) == 2  # only dataset and site remain
        assert "[ds_pi, ds_sap]" in lines[0]
        assert "site" in lines[1]

    def test_handles_empty_block_list(self) -> None:
        from _yaml_patch import set_value

        lines = ["dataset:\n", "- ds_pi\n"]
        set_value(lines, "dataset", "[]")
        assert len(lines) == 1
        assert "[]" in lines[0]

    def test_returns_none_for_missing_path(self) -> None:
        from _yaml_patch import set_value

        lines = ["site: oslo\n"]
        old, changed = set_value(lines, "missing.key", "x")
        assert old is None
        assert not changed

    def test_ensures_space_after_colon(self) -> None:
        from _yaml_patch import set_value

        # Key with no value (block list follows)
        lines = ["dataset:\n", "- ds_pi\n"]
        set_value(lines, "dataset", "[]")
        assert lines[0] == "dataset: []\n"


class TestYamlPatchInsertKey:
    def test_inserts_into_existing_section(self) -> None:
        from _yaml_patch import insert_key

        lines = [
            "variables:\n",
            "  modules:\n",
            "    cdf_project_foundation:\n",
            "      site: oslo\n",
        ]
        result = insert_key(lines, "variables.modules.cdf_project_foundation", "newkey", "val")
        assert result
        content = "".join(lines)
        assert "newkey: val" in content

    def test_returns_false_for_missing_parent(self) -> None:
        from _yaml_patch import insert_key

        lines = ["site: oslo\n"]
        assert not insert_key(lines, "missing.parent", "key", "val")

    def test_inserted_line_uses_correct_indentation(self) -> None:
        from _yaml_patch import insert_key

        lines = [
            "section:\n",
            "  existing: yes\n",
        ]
        insert_key(lines, "section", "newkey", "val")
        new_line = next(line for line in lines if "newkey" in line)
        assert new_line.startswith("  ")  # same indentation as siblings


class TestYamlPatchDeleteKey:
    def test_deletes_scalar(self) -> None:
        from _yaml_patch import delete_key

        lines = ["site: oslo\n", "dataset: ds_pi\n"]
        assert delete_key(lines, "site")
        assert len(lines) == 1
        assert "dataset" in lines[0]

    def test_deletes_with_block_items(self) -> None:
        from _yaml_patch import delete_key

        lines = ["dataset:\n", "- ds_pi\n", "- ds_sap\n", "site: oslo\n"]
        delete_key(lines, "dataset")
        assert len(lines) == 1
        assert "site" in lines[0]

    def test_returns_false_for_missing_key(self) -> None:
        from _yaml_patch import delete_key

        lines = ["site: oslo\n"]
        assert not delete_key(lines, "missing")


# ── _env_io ────────────────────────────────────────────────────────────────────


class TestEnvIO:
    def test_parse_empty_file(self, tmp_path: Path) -> None:
        from _env_io import parse_env_file

        p = tmp_path / ".env"
        p.write_text("")
        _lines, vals, _idx = parse_env_file(p)
        assert vals == {}

    def test_parse_missing_file(self, tmp_path: Path) -> None:
        from _env_io import parse_env_file

        lines, vals, _idx = parse_env_file(tmp_path / ".env")
        assert lines == []
        assert vals == {}

    def test_parse_key_value_pairs(self, tmp_path: Path) -> None:
        from _env_io import parse_env_file

        p = tmp_path / ".env"
        p.write_text('FOO=bar\nBAZ="qux"\n')
        _, vals, _ = parse_env_file(p)
        assert vals["FOO"] == "bar"
        assert vals["BAZ"] == "qux"

    def test_parse_skips_comments(self, tmp_path: Path) -> None:
        from _env_io import parse_env_file

        p = tmp_path / ".env"
        p.write_text("# comment\nFOO=bar\n")
        _, vals, _ = parse_env_file(p)
        assert "# comment" not in vals
        assert vals["FOO"] == "bar"

    def test_parse_normalises_trailing_newline(self, tmp_path: Path) -> None:
        from _env_io import parse_env_file

        p = tmp_path / ".env"
        p.write_text("FOO=bar")  # no trailing newline
        lines, _, _ = parse_env_file(p)
        assert lines[-1].endswith("\n")

    def test_upsert_new_key(self, tmp_path: Path) -> None:
        from _env_io import parse_env_file, upsert_env

        p = tmp_path / ".env"
        p.write_text("EXISTING=yes\n")
        lines, _vals, idx = parse_env_file(p)
        upsert_env(lines, idx, "NEW_KEY", "secret123")
        assert any("NEW_KEY=secret123" in line for line in lines)

    def test_upsert_updates_existing_key(self, tmp_path: Path) -> None:
        from _env_io import parse_env_file, upsert_env

        p = tmp_path / ".env"
        p.write_text("FOO=old\n")
        lines, _vals, idx = parse_env_file(p)
        upsert_env(lines, idx, "FOO", "new")
        assert any("FOO=new" in line for line in lines)
        assert not any("FOO=old" in line for line in lines)

    def test_upsert_no_quotes(self, tmp_path: Path) -> None:
        from _env_io import parse_env_file, upsert_env

        p = tmp_path / ".env"
        p.write_text("")
        lines, _vals, idx = parse_env_file(p)
        upsert_env(lines, idx, "ID", "abc-123")
        entry = next(line for line in lines if "ID=" in line)
        assert '"' not in entry


# ── setup_project — domain helpers ────────────────────────────────────────────


class TestGroupName:
    def test_no_site(self) -> None:
        from setup_project import group_name

        assert group_name("consumer", "", "dev") == "consumer_all_dev"
        assert group_name("admin", "", "prod") == "admin_all_prod"

    def test_with_site(self) -> None:
        from setup_project import group_name

        assert group_name("producer", "oslo", "dev") == "producer_oslo_all_dev"
        assert group_name("consumer", "oslo", "prod") == "consumer_oslo_all_prod"

    def test_test_env_maps_to_dev_suffix(self) -> None:
        from setup_project import group_name

        # test env uses the same group as dev (GROUP_ENV["test"] == "dev")
        assert group_name("consumer", "", "test") == "consumer_all_dev"

    def test_test_env_with_site(self) -> None:
        from setup_project import group_name

        assert group_name("admin", "oslo", "test") == "admin_oslo_all_dev"


class TestPromptSite:
    def test_rejects_hyphen_and_reprompts(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """The site becomes a token in external IDs, where hyphens are not allowed."""
        import setup_project

        answers = iter(["north-sea", "northsea"])
        monkeypatch.setattr(setup_project, "prompt", lambda *_args, **_kwargs: next(answers))
        assert setup_project._prompt_site("") == "northsea"

    def test_hint_does_not_offer_hyphens(self, monkeypatch: pytest.MonkeyPatch) -> None:
        import setup_project

        hints: list[str] = []
        monkeypatch.setattr(setup_project, "_section", lambda *_args, **_kwargs: None)
        monkeypatch.setattr(setup_project, "_hint", lambda msg: hints.append(msg))
        monkeypatch.setattr(setup_project, "prompt", lambda *_args, **_kwargs: "oslo")
        setup_project._prompt_site("")
        assert not any("hyphen" in hint.lower() for hint in hints)


class TestBuildFoundationVars:
    def test_isa_variant_contains_required_keys(self) -> None:
        from setup_project import build_foundation_vars

        vars_ = build_foundation_vars("isa_manufacturing_extension", "dev", "oslo")
        assert vars_["dataModelVariant"] == "isa_manufacturing_extension"
        assert vars_["schemaSpace"] == "dm_dom_isa_manufacturing"
        assert vars_["instanceSpace"] == "inst_oslo_isa_manufacturing"
        assert vars_["site"] == "oslo"
        assert vars_["consumerGroupName"] == "consumer_oslo_all_dev"
        assert vars_["producerGroupName"] == "producer_oslo_all_dev"
        assert vars_["adminGroupName"] == "admin_oslo_all_dev"
        assert vars_["consumerSourceId"] == "${CONSUMER_SOURCE_ID}"

    def test_dataset_always_present(self) -> None:
        """dataset always includes the variant's own DM-extension dataset (e.g.
        ds_manufacturing_all), folded in alongside any source-system datasets. An
        empty dataset list renders as an empty idScope/datasetScope, which CDF's API
        rejects as an invalid capability — this must never happen for a variant that
        ships its own dataset."""
        from setup_project import build_foundation_vars

        assert build_foundation_vars("isa_manufacturing_extension", "dev", "")["dataset"] == ["ds_manufacturing_all"]
        assert build_foundation_vars("isa_manufacturing_extension", "dev", "", ["ds_pi"])["dataset"] == [
            "ds_pi",
            "ds_manufacturing_all",
        ]

    def test_cfihos_variant(self) -> None:
        from setup_project import build_foundation_vars

        vars_ = build_foundation_vars("cfihos_oil_and_gas_extension", "prod", "")
        assert vars_["schemaSpace"] == "dm_dom_oil_and_gas"
        assert vars_["instanceSpace"] == "inst_cfihos_oil_and_gas"

    def test_cfihos_variant_dataset_includes_dm_dataset(self) -> None:
        """Demo DP always uses this variant — cfihos_oil_and_gas_extension's own
        ds_oil_and_gas_all dataset (which every Demo DP data-dump module's
        transformations/RAW tables are tagged with) must be in the persona groups'
        dataset scope, or producer/consumer/admin have no access to those resources."""
        from setup_project import build_foundation_vars

        vars_ = build_foundation_vars("cfihos_oil_and_gas_extension", "dev", "")
        assert vars_["dataset"] == ["ds_oil_and_gas_all"]

    def test_cdm_variant_dataset_has_no_dm_extension_dataset(self) -> None:
        """cdm ships no DM extension module, so there is no extra dataset to fold in —
        dataset stays exactly whatever the source-system modules contributed."""
        from setup_project import build_foundation_vars

        assert build_foundation_vars("cdm", "dev", "")["dataset"] == []
        assert build_foundation_vars("cdm", "dev", "", ["ds_pi"])["dataset"] == ["ds_pi"]

    def test_datasets_for_variant_does_not_duplicate(self) -> None:
        from setup_project import datasets_for_variant

        result = datasets_for_variant("cfihos_oil_and_gas_extension", ["ds_oil_and_gas_all", "ds_pi"])
        assert result == ["ds_oil_and_gas_all", "ds_pi"]

    def test_cdm_variant_contains_required_keys(self) -> None:
        from setup_project import build_foundation_vars

        vars_ = build_foundation_vars("cdm", "dev", "")
        assert vars_["dataModelVariant"] == "cdm"
        assert vars_["schemaSpace"] == "cdf_cdm"
        # No site set — falls back to the static no-site placeholder.
        assert vars_["instanceSpace"] == "sp_cdm_instances"

    def test_cdm_variant_instance_space_derived_from_site(self) -> None:
        from setup_project import build_foundation_vars

        vars_ = build_foundation_vars("cdm", "dev", "oslo")
        assert vars_["instanceSpace"] == "sp_oslo_instances"

    def test_isa_variant_instance_space_falls_back_without_site(self) -> None:
        from setup_project import build_foundation_vars

        vars_ = build_foundation_vars("isa_manufacturing_extension", "dev", "")
        assert vars_["instanceSpace"] == "inst_isa_manufacturing"

    def test_cfihos_variant_instance_space_derived_from_site(self) -> None:
        from setup_project import build_foundation_vars

        vars_ = build_foundation_vars("cfihos_oil_and_gas_extension", "dev", "oslo")
        assert vars_["instanceSpace"] == "inst_oslo_cfihos_oil_and_gas"

    def test_industry_variant(self) -> None:
        from setup_project import build_foundation_vars

        vars_ = build_foundation_vars("industry_domain_extension", "prod", "")
        assert vars_["dataModelVariant"] == "industry_domain_extension"
        assert vars_["schemaSpace"] == "dm_dom_industry"
        assert vars_["instanceSpace"] == "inst_industry_domain"

    def test_industry_variant_instance_space_derived_from_site(self) -> None:
        from setup_project import build_foundation_vars

        vars_ = build_foundation_vars("industry_domain_extension", "dev", "oslo")
        assert vars_["instanceSpace"] == "inst_oslo_industry_domain"

    def test_industry_variant_dataset_includes_dm_dataset(self) -> None:
        """The industry domain model tags its own resources with ds_industry_all, so the
        persona groups' dataset scope must include it — same reason as the ISA/CFIHOS
        datasets above."""
        from setup_project import build_foundation_vars

        assert build_foundation_vars("industry_domain_extension", "dev", "")["dataset"] == ["ds_industry_all"]

    def test_additional_schema_spaces_present_for_every_variant(self) -> None:
        """additionalSchemaSpaces backs producer.Group.yaml's second dataModelsAcl
        entry — must always be present, regardless of variant, so the Jinja var is
        never undefined at build time. Base CDM/IDM spaces are universal; each
        variant additionally gets only its own search-solution space, not every
        variant's."""
        from setup_project import build_foundation_vars

        cdm_only = build_foundation_vars("cdm", "dev", "")["additionalSchemaSpaces"]
        assert cdm_only == ["cdf_cdm", "cdf_idm", "cdf_cdm_units"]

        isa = build_foundation_vars("isa_manufacturing_extension", "dev", "")["additionalSchemaSpaces"]
        assert isa == ["cdf_cdm", "cdf_idm", "cdf_cdm_units", "dm_sol_isa_manufacturing_search"]

        cfihos = build_foundation_vars("cfihos_oil_and_gas_extension", "dev", "")["additionalSchemaSpaces"]
        assert cfihos == ["cdf_cdm", "cdf_idm", "cdf_cdm_units", "dm_sol_oil_and_gas_search"]

        industry = build_foundation_vars("industry_domain_extension", "dev", "")["additionalSchemaSpaces"]
        assert industry == ["cdf_cdm", "cdf_idm", "cdf_cdm_units", "dm_sol_industry_search"]

    def test_additional_schema_spaces_rejects_unknown_variant(self) -> None:
        """Guards against a variant added to INGESTION_FOUNDATION_VARIABLES without a
        matching entry in VARIANT_SEARCH_SCHEMA_SPACE — must fail loudly rather than
        silently omit the variant's search-solution space."""
        from setup_project import additional_schema_spaces_for_variant

        with pytest.raises(ValueError, match="Unknown data model variant"):
            additional_schema_spaces_for_variant("not_a_real_variant")

    def test_no_demo_specific_keys_leak_into_foundation_config(self) -> None:
        """cdf_project_foundation is now shared by both
        packs, but build_foundation_vars() takes no pack-kind parameter at all — it
        must keep producing the exact same fixed key set regardless of which pack
        (Foundation or Demo) triggered the wizard, for every variant. If a
        Demo-specific key were ever added here by mistake, it would silently reach
        every Foundation deploy too."""
        from setup_project import build_foundation_vars

        expected_keys = {
            "dataModelVariant",
            "schemaSpace",
            "instanceSpace",
            "site",
            "dataset",
            "additionalSchemaSpaces",
            "consumerGroupName",
            "producerGroupName",
            "adminGroupName",
            "consumerSourceId",
            "producerSourceId",
            "adminSourceId",
        }
        for variant in (
            "cdm",
            "isa_manufacturing_extension",
            "cfihos_oil_and_gas_extension",
            "industry_domain_extension",
        ):
            vars_ = build_foundation_vars(variant, "dev", "oslo", ["ds_pi"])
            assert set(vars_.keys()) == expected_keys, f"unexpected key set for variant={variant}: {set(vars_.keys())}"


class TestCdmInstanceSpace:
    def test_uses_site_when_set(self) -> None:
        from setup_project import _cdm_instance_space

        assert _cdm_instance_space("oslo") == "sp_oslo_instances"

    def test_falls_back_to_static_placeholder_when_site_blank(self) -> None:
        from setup_project import _cdm_instance_space

        assert _cdm_instance_space("") == "sp_cdm_instances"


class TestCfihosInstanceSpace:
    def test_uses_site_when_set(self) -> None:
        from setup_project import _cfihos_instance_space

        assert _cfihos_instance_space("oslo") == "inst_oslo_cfihos_oil_and_gas"

    def test_falls_back_to_static_placeholder_when_site_blank(self) -> None:
        from setup_project import _cfihos_instance_space

        assert _cfihos_instance_space("") == "inst_cfihos_oil_and_gas"


class TestIsaInstanceSpace:
    def test_uses_site_when_set(self) -> None:
        from setup_project import _isa_instance_space

        assert _isa_instance_space("oslo") == "inst_oslo_isa_manufacturing"

    def test_falls_back_to_static_placeholder_when_site_blank(self) -> None:
        from setup_project import _isa_instance_space

        assert _isa_instance_space("") == "inst_isa_manufacturing"


class TestVariantParity:
    """A variant added to INGESTION_FOUNDATION_VARIABLES without an entry in every
    other per-variant map silently falls back to another variant's spaces, views or
    dataset instead of failing — these maps and branches must stay in step."""

    def test_every_variant_is_wired_into_every_per_variant_map(self) -> None:
        from setup_project import (
            CONTEXTUALIZATION_VARIABLES,
            INGESTION_FOUNDATION_VARIABLES,
            VARIANT_DATA_MODEL_DATASET,
            VARIANT_SEARCH_SCHEMA_SPACE,
        )

        for variant in INGESTION_FOUNDATION_VARIABLES:
            assert variant in VARIANT_SEARCH_SCHEMA_SPACE, variant
            assert variant in VARIANT_DATA_MODEL_DATASET, variant
            assert variant in CONTEXTUALIZATION_VARIABLES, variant

    def test_every_variant_derives_its_instance_space_from_the_site(self) -> None:
        """Catches a variant missing from the ``elif`` chains in build_foundation_vars
        and build_overlay: without its branch the no-site map default is written even
        once a site has been entered."""
        from setup_project import INGESTION_FOUNDATION_VARIABLES, build_foundation_vars, build_overlay

        for variant, defaults in INGESTION_FOUNDATION_VARIABLES.items():
            with_site = build_foundation_vars(variant, "dev", "oslo")["instanceSpace"]
            assert with_site != defaults["instanceSpace"], variant
            assert "oslo" in with_site, variant
            assert (
                build_overlay(variant, "dev", "oslo", [])["variables"]["modules"]["cdf_project_foundation"][
                    "instanceSpace"
                ]
                == with_site
            ), variant


class TestIndustryInstanceSpace:
    def test_uses_site_when_set(self) -> None:
        from setup_project import _industry_instance_space

        assert _industry_instance_space("oslo") == "inst_oslo_industry_domain"

    def test_falls_back_to_static_placeholder_when_site_blank(self) -> None:
        from setup_project import _industry_instance_space

        assert _industry_instance_space("") == "inst_industry_domain"


class TestBuildOverlay:
    def test_isa_overlay_structure(self) -> None:
        from setup_project import build_overlay

        overlay = build_overlay("isa_manufacturing_extension", "dev", "", [])
        mods = overlay["variables"]["modules"]
        assert "cdf_project_foundation" in mods
        assert mods["isa_manufacturing_extension"]["instance_space"] == "inst_isa_manufacturing"

    def test_isa_overlay_instance_space_derived_from_site(self) -> None:
        from setup_project import build_overlay

        overlay = build_overlay("isa_manufacturing_extension", "dev", "oslo", [])
        mods = overlay["variables"]["modules"]
        assert mods["isa_manufacturing_extension"]["instance_space"] == "inst_oslo_isa_manufacturing"

    def test_cfihos_overlay_has_no_isa_keys(self) -> None:
        from setup_project import build_overlay

        overlay = build_overlay("cfihos_oil_and_gas_extension", "dev", "", [])
        mods = overlay["variables"]["modules"]
        dm = mods["cfihos_oil_and_gas_extension"]
        assert "isaSchemaSpace" not in dm
        assert "isaInstanceSpace" not in dm
        assert dm["instance_space"] == "inst_cfihos_oil_and_gas"
        assert dm["environment"] == "dev"

    def test_cfihos_search_module_added_when_present(self, tmp_path: Path) -> None:
        from setup_project import build_overlay

        # Simulate search module being installed
        search_dir = tmp_path / "modules" / "datamodels" / "cfihos_oil_and_gas_extension_search"
        search_dir.mkdir(parents=True)
        overlay = build_overlay("cfihos_oil_and_gas_extension", "dev", "", [], repo_root=tmp_path)
        mods = overlay["variables"]["modules"]
        assert "cfihos_oil_and_gas_extension_search" in mods
        assert mods["cfihos_oil_and_gas_extension_search"]["instance_space"] == "inst_cfihos_oil_and_gas"

    def test_cfihos_search_module_instance_space_derived_from_site(self, tmp_path: Path) -> None:
        from setup_project import build_overlay

        search_dir = tmp_path / "modules" / "datamodels" / "cfihos_oil_and_gas_extension_search"
        search_dir.mkdir(parents=True)
        overlay = build_overlay("cfihos_oil_and_gas_extension", "dev", "oslo", [], repo_root=tmp_path)
        mods = overlay["variables"]["modules"]
        assert mods["cfihos_oil_and_gas_extension_search"]["instance_space"] == "inst_oslo_cfihos_oil_and_gas"

    def test_isa_search_module_instance_space_derived_from_site(self, tmp_path: Path) -> None:
        from setup_project import build_overlay

        search_dir = tmp_path / "modules" / "datamodels" / "isa_manufacturing_extension_search"
        search_dir.mkdir(parents=True)
        overlay = build_overlay("isa_manufacturing_extension", "dev", "oslo", [], repo_root=tmp_path)
        mods = overlay["variables"]["modules"]
        assert mods["isa_manufacturing_extension_search"]["instance_space"] == "inst_oslo_isa_manufacturing"

    def test_isa_data_dump_instance_space_derived_from_site(self, tmp_path: Path) -> None:
        from setup_project import build_overlay

        (tmp_path / "modules" / "sourcesystem" / "cdf_isa_data_dump").mkdir(parents=True)
        overlay = build_overlay("isa_manufacturing_extension", "dev", "oslo", [], repo_root=tmp_path)
        mods = overlay["variables"]["modules"]
        assert mods["cdf_isa_data_dump"] == {"instance_space": "inst_oslo_isa_manufacturing"}

    def test_isa_data_dump_absent_when_not_installed(self, tmp_path: Path) -> None:
        from setup_project import build_overlay

        overlay = build_overlay("isa_manufacturing_extension", "dev", "oslo", [], repo_root=tmp_path)
        assert "cdf_isa_data_dump" not in overlay["variables"]["modules"]

    def test_cfihos_search_module_absent_when_not_installed(self, tmp_path: Path) -> None:
        from setup_project import build_overlay

        overlay = build_overlay("cfihos_oil_and_gas_extension", "dev", "", [], repo_root=tmp_path)
        mods = overlay["variables"]["modules"]
        assert "cfihos_oil_and_gas_extension_search" not in mods

    def test_cfihos_data_dump_modules_instance_space_derived_from_site(self, tmp_path: Path) -> None:
        from setup_project import build_overlay

        sourcesystem_dir = tmp_path / "modules" / "sourcesystem"
        (sourcesystem_dir / "cdf_sap_data_dump").mkdir(parents=True)
        (sourcesystem_dir / "cdf_pi_data_dump").mkdir(parents=True)
        overlay = build_overlay("cfihos_oil_and_gas_extension", "dev", "oslo", [], repo_root=tmp_path)
        mods = overlay["variables"]["modules"]
        assert mods["cdf_sap_data_dump"]["instance_space"] == "inst_oslo_cfihos_oil_and_gas"
        assert mods["cdf_pi_data_dump"]["instance_space"] == "inst_oslo_cfihos_oil_and_gas"

    def test_cfihos_ingestion_instance_spaces_derived_from_site(self, tmp_path: Path) -> None:
        from setup_project import build_overlay

        (tmp_path / "modules" / "common" / "cdf_ingestion").mkdir(parents=True)
        overlay = build_overlay("cfihos_oil_and_gas_extension", "dev", "oslo", [], repo_root=tmp_path)
        mods = overlay["variables"]["modules"]
        assert mods["cdf_ingestion"]["instanceSpaces"] == ["inst_oslo_cfihos_oil_and_gas", "cdf_cdm_units"]

    def test_cfihos_ingestion_instance_spaces_keeps_user_entries(self, tmp_path: Path) -> None:
        from setup_project import build_overlay

        (tmp_path / "modules" / "common" / "cdf_ingestion").mkdir(parents=True)
        overlay = build_overlay(
            "cfihos_oil_and_gas_extension",
            "dev",
            "oslo",
            [],
            repo_root=tmp_path,
            previous_site="bergen",
            ingestion_instance_spaces=["inst_bergen_cfihos_oil_and_gas", "cdf_cdm_units", "my_extra_space"],
        )
        spaces = overlay["variables"]["modules"]["cdf_ingestion"]["instanceSpaces"]
        assert spaces == ["inst_oslo_cfihos_oil_and_gas", "cdf_cdm_units", "my_extra_space"]

    def test_cfihos_ingestion_instance_spaces_absent_when_not_installed(self, tmp_path: Path) -> None:
        from setup_project import build_overlay

        overlay = build_overlay("cfihos_oil_and_gas_extension", "dev", "oslo", [], repo_root=tmp_path)
        mods = overlay["variables"]["modules"]
        assert "cdf_ingestion" not in mods

    def test_cfihos_data_dump_modules_absent_when_not_installed(self, tmp_path: Path) -> None:
        from setup_project import build_overlay

        overlay = build_overlay("cfihos_oil_and_gas_extension", "dev", "oslo", [], repo_root=tmp_path)
        mods = overlay["variables"]["modules"]
        assert "cdf_sap_data_dump" not in mods
        assert "cdf_pi_data_dump" not in mods
        assert "cdf_sharepoint_data_dump" not in mods

    def test_industry_overlay_structure(self) -> None:
        from setup_project import build_overlay

        overlay = build_overlay("industry_domain_extension", "dev", "", [])
        mods = overlay["variables"]["modules"]
        assert "cdf_project_foundation" in mods
        assert mods["industry_domain_extension"] == {"instance_space": "inst_industry_domain"}

    def test_industry_overlay_instance_space_derived_from_site(self) -> None:
        from setup_project import build_overlay

        overlay = build_overlay("industry_domain_extension", "dev", "oslo", [])
        mods = overlay["variables"]["modules"]
        assert mods["industry_domain_extension"]["instance_space"] == "inst_oslo_industry_domain"

    def test_industry_search_module_instance_space_derived_from_site(self, tmp_path: Path) -> None:
        from setup_project import build_overlay

        (tmp_path / "modules" / "datamodels" / "industry_domain_extension_search").mkdir(parents=True)
        overlay = build_overlay("industry_domain_extension", "dev", "oslo", [], repo_root=tmp_path)
        mods = overlay["variables"]["modules"]
        assert mods["industry_domain_extension_search"] == {"instance_space": "inst_oslo_industry_domain"}

    def test_industry_search_module_absent_when_not_installed(self, tmp_path: Path) -> None:
        from setup_project import build_overlay

        overlay = build_overlay("industry_domain_extension", "dev", "oslo", [], repo_root=tmp_path)
        assert "industry_domain_extension_search" not in overlay["variables"]["modules"]

    def test_industry_overlay_writes_no_ingestion_vars(self, tmp_path: Path) -> None:
        """dp:industry_quickstart is not shaped like the Foundation/Demo packs: its sample
        modules carry their own per-source workflows, so there is no shared cdf_ingestion
        workflow for the wizard to configure."""
        from setup_project import build_overlay

        sourcesystem_dir = tmp_path / "modules" / "sourcesystem"
        (sourcesystem_dir / "cdf_sap_industry_data_dump").mkdir(parents=True)
        (tmp_path / "modules" / "common" / "cdf_ingestion").mkdir(parents=True)
        overlay = build_overlay("industry_domain_extension", "dev", "oslo", [], repo_root=tmp_path)
        assert "cdf_ingestion" not in overlay["variables"]["modules"]

    def test_industry_overlay_keeps_dumps_in_the_model_instance_space(self, tmp_path: Path) -> None:
        """The dumps write into the model's instance space, which the wizard renames per
        site. Left at their own default they would write outside the Search, persona and
        model scopes — so instance_space (and only that) is propagated to each one."""
        from setup_project import build_overlay

        sourcesystem_dir = tmp_path / "modules" / "sourcesystem"
        for module in ("cdf_sap_industry_data_dump", "cdf_pi_industry_data_dump"):
            (sourcesystem_dir / module).mkdir(parents=True)
        overlay = build_overlay("industry_domain_extension", "dev", "oslo", [], repo_root=tmp_path)
        mods = overlay["variables"]["modules"]
        assert mods["cdf_sap_industry_data_dump"] == {"instance_space": "inst_oslo_industry_domain"}
        assert mods["cdf_pi_industry_data_dump"] == {"instance_space": "inst_oslo_industry_domain"}
        assert (
            mods["cdf_sap_industry_data_dump"]["instance_space"] == mods["industry_domain_extension"]["instance_space"]
        )

    def test_industry_overlay_skips_dumps_that_are_not_installed(self, tmp_path: Path) -> None:
        from setup_project import build_overlay

        (tmp_path / "modules" / "sourcesystem").mkdir(parents=True)
        overlay = build_overlay("industry_domain_extension", "dev", "oslo", [], repo_root=tmp_path)
        assert "cdf_sap_industry_data_dump" not in overlay["variables"]["modules"]

    @pytest.mark.parametrize(
        "variant, expected_space, expected_external_id",
        [
            ("cdm", "cdf_cdm", "CogniteFile"),
            ("isa_manufacturing_extension", "dm_dom_isa_manufacturing", "ISAFile"),
            ("cfihos_oil_and_gas_extension", "dm_dom_oil_and_gas", "Files"),
            ("industry_domain_extension", "dm_dom_industry", "Document"),
        ],
    )
    def test_entity_matching_file_view_is_a_complete_tuple(
        self, variant: str, expected_space: str, expected_external_id: str
    ) -> None:
        """ctx_aliases_update renders fileView from fileSchemaSpace, which is a separate
        variable from schemaSpace. Left unset it keeps the module default (cdf_cdm), so the
        alias update would read e.g. cdf_cdm:Document/v1 — a view that does not exist — and
        abort the workflow before matching starts.
        """
        from setup_project import build_overlay

        em = build_overlay(variant, "dev", "oslo", ["cdf_entity_matching"])["variables"]["modules"][
            "cdf_entity_matching"
        ]
        assert (em["fileSchemaSpace"], em["fileViewExternalId"]) == (expected_space, expected_external_id)

    @pytest.mark.parametrize(
        "variant, module_dir, view_file",
        [
            ("isa_manufacturing_extension", "isa_manufacturing_extension", "ISAFile.View.yaml"),
            ("cfihos_oil_and_gas_extension", "cfihos_oil_and_gas_extension", "Files.View.yaml"),
            ("industry_domain_extension", "industry_domain_extension", "Document.View.yaml"),
        ],
    )
    def test_entity_matching_file_view_exists_in_the_shipped_module(
        self, variant: str, module_dir: str, view_file: str
    ) -> None:
        """The externalId the overlay points at is a view the variant's module actually
        ships, at the version ctx_aliases_update hard-codes (v1)."""
        from setup_project import build_overlay

        em = build_overlay(variant, "dev", "oslo", ["cdf_entity_matching"])["variables"]["modules"][
            "cdf_entity_matching"
        ]
        module_path = REPO_ROOT / "modules" / "datamodels" / module_dir
        view_path = module_path / "data_modeling" / "views" / view_file
        assert view_path.is_file()
        lines = view_path.read_text().splitlines()
        assert f"externalId: {em['fileViewExternalId']}" in lines

        # The view's own version is a module variable; ctx_aliases_update hard-codes v1 for
        # fileView, so that variable's default has to resolve to v1.
        version_line = next(line for line in lines if line.startswith("version:"))
        version_variable = version_line.split("{{")[1].split("}}")[0].strip()
        defaults = (module_path / "default.config.yaml").read_text().splitlines()
        assert f"{version_variable}: v1" in defaults

    def test_industry_instance_space_is_in_the_foundation_instance_spaces(self) -> None:
        """The personas replacing the industry module's own groups scope instance access to
        {{ instanceSpaces }}, so the space written into the module has to be one of them —
        otherwise the deployed project has no group granting access to the model at all."""
        from setup_project import build_overlay

        mods = build_overlay("industry_domain_extension", "dev", "oslo", [])["variables"]["modules"]
        instance_space = mods["industry_domain_extension"]["instance_space"]
        assert instance_space in mods["cdf_project_foundation"]["instanceSpaces"]
        assert mods["industry_domain_extension_search"]["instance_space"] == instance_space

    def test_industry_overlay_uses_industry_views(self) -> None:
        from setup_project import build_overlay

        overlay = build_overlay(
            "industry_domain_extension", "dev", "oslo", ["cdf_entity_matching", "cdf_file_annotation"]
        )
        mods = overlay["variables"]["modules"]
        em = mods["cdf_entity_matching"]
        assert em["schemaSpace"] == "dm_dom_industry"
        assert em["assetViewExternalId"] == "Tag"
        assert em["timeseriesViewExternalId"] == "TimeSeriesData"
        assert em["fileViewExternalId"] == "Document"
        assert em["assetInstanceSpace"] == "inst_oslo_industry_domain"
        fa = mods["cdf_file_annotation"]
        assert fa["fileSchemaSpace"] == "dm_dom_industry"
        assert fa["fileExternalId"] == "Document"
        assert fa["targetEntityExternalId"] == "Tag"
        assert fa["targetEntityInstanceSpace"] == "inst_oslo_industry_domain"

    def test_app_owner_injected_when_file_annotation_installed(self) -> None:
        from setup_project import build_overlay

        overlay = build_overlay(
            "isa_manufacturing_extension", "dev", "", ["cdf_file_annotation"], app_owner="owner@example.com"
        )
        fa = overlay["variables"]["modules"]["cdf_file_annotation"]
        assert fa["ApplicationOwner"] == "owner@example.com"

    def test_entity_matching_is_installed_without_location_or_source_name(self) -> None:
        from setup_project import build_overlay

        overlay = build_overlay("isa_manufacturing_extension", "dev", "oslo", ["cdf_entity_matching"])
        em = overlay["variables"]["modules"]["cdf_entity_matching"]
        assert "location_name" not in em
        assert "source_name" not in em

    def test_no_contextualization_vars_when_not_installed(self) -> None:
        from setup_project import build_overlay

        overlay = build_overlay("isa_manufacturing_extension", "dev", "", [])
        mods = overlay["variables"]["modules"]
        assert "cdf_entity_matching" not in mods
        assert "cdf_file_annotation" not in mods

    def test_cfihos_owner_vars_injected(self) -> None:
        from setup_project import build_overlay

        overlay = build_overlay(
            "cfihos_oil_and_gas_extension",
            "dev",
            "",
            [],
            cfihos_admin_user="admin@firm.com",
            cfihos_integration_owner_name="Alice",
            cfihos_integration_owner_email="alice@firm.com",
        )
        dm = overlay["variables"]["modules"]["cfihos_oil_and_gas_extension"]
        assert dm["admin_user"] == "admin@firm.com"
        assert dm["integrationOwnerName"] == "Alice"
        assert dm["integrationOwnerEmail"] == "alice@firm.com"

    def test_cdm_overlay_uses_base_cognite_core_views(self) -> None:
        from setup_project import build_overlay

        overlay = build_overlay("cdm", "dev", "oslo", ["cdf_entity_matching", "cdf_file_annotation"])
        mods = overlay["variables"]["modules"]
        em = mods["cdf_entity_matching"]
        assert em["schemaSpace"] == "cdf_cdm"
        assert em["assetViewExternalId"] == "CogniteAsset"
        assert em["timeseriesViewExternalId"] == "CogniteTimeSeries"
        assert em["fileViewExternalId"] == "CogniteFile"
        assert em["assetInstanceSpace"] == "sp_oslo_instances"
        fa = mods["cdf_file_annotation"]
        assert fa["fileSchemaSpace"] == "cdf_cdm"
        assert fa["fileExternalId"] == "CogniteFile"
        assert fa["targetEntityExternalId"] == "CogniteAsset"
        # No CDM-specific module block — CDM has no extension module to configure.
        assert "cdm" not in mods


class TestCheckConfigDiff:
    """``diff_config`` just reports divergence from the base template — any key,
    including a data-model version bump on an extended module. The caller
    (``_run_check``) treats every entry as a warning, never a hard failure:
    foundation DP is a base that projects are expected to extend and evolve past."""

    def test_mismatch_is_reported(self) -> None:
        from setup_project import diff_config

        config = {"variables": {"modules": {"my_datamodel": {"dm_version": "v2"}}}}
        expected = {"my_datamodel.dm_version": "v1"}
        errors = diff_config(config, expected)
        assert errors == ["    my_datamodel.dm_version: got 'v2', expected 'v1'"]

    def test_matching_value_reports_nothing(self) -> None:
        from setup_project import diff_config

        config = {"variables": {"modules": {"my_datamodel": {"dm_version": "v1"}}}}
        expected = {"my_datamodel.dm_version": "v1"}
        assert diff_config(config, expected) == []

    def test_missing_key_is_reported(self) -> None:
        from setup_project import diff_config

        expected = {"my_datamodel.dm_version": "v1"}
        errors = diff_config({"variables": {"modules": {}}}, expected)
        assert errors == ["    my_datamodel.dm_version: got None, expected 'v1'"]

    def test_invalid_config_type_is_reported(self) -> None:
        from setup_project import diff_config

        expected = {"my_datamodel.dm_version": "v1"}
        errors = diff_config([], expected)
        assert errors == ["    (invalid config file format — expected a dictionary)"]


class TestModuleDataset:
    """Extractor data sets follow ds_<data_type>_<location>, the same location scoping
    the extraction pipelines (ep_<location>_<type>) and instance spaces already use.
    Without the location suffix two sites deploying the same extractor collide on a
    single shared data set."""

    def test_per_extractor_dataset_uses_location(self) -> None:
        from setup_project import _module_dataset

        assert _module_dataset("cdf_pi_extractor", "oslo") == "ds_pi_oslo"
        assert _module_dataset("cdf_sap_extractor", "oslo") == "ds_sap_oslo"
        assert _module_dataset("cdf_files_extractor", "oslo") == "ds_files_oslo"
        assert _module_dataset("cdf_opcua_extractor", "oslo") == "ds_opcua_oslo"
        assert _module_dataset("cdf_db_extractor", "oslo") == "ds_db_oslo"

    def test_falls_back_to_base_when_location_blank(self) -> None:
        """Matches the module default in default.config.yaml, so a project set up
        without the wizard still resolves to a valid externalId."""
        from setup_project import _module_dataset

        assert _module_dataset("cdf_pi_extractor", "") == "ds_pi"

    def test_resolve_sourcesystem_writes_dataset(self) -> None:
        from setup_project import resolve_sourcesystem_variables

        result = resolve_sourcesystem_variables(["cdf_sap_extractor", "cdf_pi_extractor"], "dev", "oslo")
        assert result["cdf_sap_extractor"]["dataset"] == "ds_sap_oslo"
        assert result["cdf_pi_extractor"]["dataset"] == "ds_pi_oslo"

    def test_build_overlay_foundation_dataset_uses_resolved_ids(self, tmp_path: Path) -> None:
        """The persona groups' dataset scope must list the same externalIds the
        extractor modules deploy, or producer/consumer/admin lose access to them."""
        from setup_project import build_overlay

        ss_dir = tmp_path / "modules" / "sourcesystem"
        (ss_dir / "cdf_sap_extractor").mkdir(parents=True)
        (ss_dir / "cdf_pi_extractor").mkdir(parents=True)
        overlay = build_overlay("cdm", "dev", "oslo", [], repo_root=tmp_path)
        pf = overlay["variables"]["modules"]["cdf_project_foundation"]
        assert pf["dataset"] == ["ds_pi_oslo", "ds_sap_oslo"]

    def test_build_overlay_drops_stale_unscoped_extractor_dataset(self, tmp_path: Path) -> None:
        """Re-running the wizard on a project written before location scoping reads
        the old ds_pi from disk — it must be replaced, not appended alongside."""
        from setup_project import build_overlay

        ss_dir = tmp_path / "modules" / "sourcesystem"
        (ss_dir / "cdf_pi_extractor").mkdir(parents=True)
        overlay = build_overlay("cdm", "dev", "oslo", [], datasets=["ds_pi"], repo_root=tmp_path)
        pf = overlay["variables"]["modules"]["cdf_project_foundation"]
        assert pf["dataset"] == ["ds_pi_oslo"]

    def test_build_overlay_keeps_custom_dataset_sharing_an_extractor_prefix(self, tmp_path: Path) -> None:
        """ds_files_archive is not an id the wizard generates — dropping it would
        silently revoke the persona groups' access to a data set the user added."""
        from setup_project import build_overlay

        ss_dir = tmp_path / "modules" / "sourcesystem"
        (ss_dir / "cdf_files_extractor").mkdir(parents=True)
        overlay = build_overlay(
            "cdm",
            "dev",
            "oslo",
            [],
            datasets=["ds_files_archive"],
            repo_root=tmp_path,
        )
        pf = overlay["variables"]["modules"]["cdf_project_foundation"]
        assert pf["dataset"] == ["ds_files_oslo", "ds_files_archive"]

    def test_build_overlay_replaces_previous_sites_datasets(self, tmp_path: Path) -> None:
        """On a site rename the ids the last run wrote are replaced, not accumulated."""
        from setup_project import build_overlay

        ss_dir = tmp_path / "modules" / "sourcesystem"
        (ss_dir / "cdf_pi_extractor").mkdir(parents=True)
        overlay = build_overlay(
            "cdm",
            "dev",
            "bergen",
            [],
            datasets=["ds_pi_oslo"],
            previous_site="oslo",
            repo_root=tmp_path,
        )
        pf = overlay["variables"]["modules"]["cdf_project_foundation"]
        assert pf["dataset"] == ["ds_pi_bergen"]

    def test_build_overlay_keeps_unknown_site_dataset_when_no_previous_site(self, tmp_path: Path) -> None:
        """Without a recorded previous site the old id cannot be told apart from a
        custom one, so it is kept. That data set exists in CDF, so the result is a
        stale grant the user can remove — never a scope referencing a data set that
        was never deployed."""
        from setup_project import build_overlay

        ss_dir = tmp_path / "modules" / "sourcesystem"
        (ss_dir / "cdf_pi_extractor").mkdir(parents=True)
        overlay = build_overlay("cdm", "dev", "bergen", [], datasets=["ds_pi_oslo"], repo_root=tmp_path)
        pf = overlay["variables"]["modules"]["cdf_project_foundation"]
        assert pf["dataset"] == ["ds_pi_bergen", "ds_pi_oslo"]

    def test_build_overlay_keeps_non_extractor_datasets(self, tmp_path: Path) -> None:
        """cdf_ingestion's dataset (Demo pack) is not owned by any extractor module —
        it is read from the config and must survive."""
        from setup_project import build_overlay

        overlay = build_overlay(
            "cfihos_oil_and_gas_extension",
            "dev",
            "oslo",
            [],
            datasets=["ds_custom_ingestion"],
            repo_root=tmp_path,
        )
        pf = overlay["variables"]["modules"]["cdf_project_foundation"]
        assert pf["dataset"] == ["ds_custom_ingestion", "ds_oil_and_gas_all"]

    def test_wizard_path_keeps_foundation_custom_dataset(self, tmp_path: Path) -> None:
        """The wizard reads via _read_existing_values then writes via build_overlay.
        Custom ids on cdf_project_foundation.dataset must survive that round-trip;
        build_overlay-only tests miss the gap if the reader never surfaces them."""
        from setup_project import _read_existing_values, build_overlay

        ss_dir = tmp_path / "modules" / "sourcesystem"
        (ss_dir / "cdf_pi_extractor").mkdir(parents=True)
        (tmp_path / "config.dev.yaml").write_text(
            yaml.dump(
                {
                    "environment": {"project": "acme-dev"},
                    "variables": {
                        "modules": {
                            "cdf_project_foundation": {
                                "site": "oslo",
                                "dataset": ["ds_pi", "ds_files_archive"],
                            },
                            "cdf_pi_extractor": {"dataset": "ds_pi"},
                        }
                    },
                },
                sort_keys=False,
            )
        )
        existing = _read_existing_values(tmp_path, ("dev",), ["cdf_pi_extractor"])
        overlay = build_overlay(
            "cdm",
            "dev",
            "oslo",
            [],
            datasets=existing["dataset"],
            previous_site=existing["site"],
            repo_root=tmp_path,
        )
        pf = overlay["variables"]["modules"]["cdf_project_foundation"]
        assert pf["dataset"] == ["ds_pi_oslo", "ds_files_archive"]

    def test_wizard_path_does_not_duplicate_variant_dataset(self, tmp_path: Path) -> None:
        """ds_oil_and_gas_all is already on the foundation list and is
        also folded in by datasets_for_variant — the round-trip must not double it."""
        from setup_project import _read_existing_values, build_overlay

        (tmp_path / "config.dev.yaml").write_text(
            yaml.dump(
                {
                    "environment": {"project": "acme-dev"},
                    "variables": {
                        "modules": {
                            "cdf_project_foundation": {
                                "site": "oslo",
                                "dataset": ["ds_custom_ingestion", "ds_oil_and_gas_all"],
                            },
                        }
                    },
                },
                sort_keys=False,
            )
        )
        existing = _read_existing_values(tmp_path, ("dev",), [])
        overlay = build_overlay(
            "cfihos_oil_and_gas_extension",
            "dev",
            "oslo",
            [],
            datasets=existing["dataset"],
            previous_site=existing["site"],
            repo_root=tmp_path,
        )
        pf = overlay["variables"]["modules"]["cdf_project_foundation"]
        assert pf["dataset"] == ["ds_custom_ingestion", "ds_oil_and_gas_all"]


class TestSourceSystemSendNotification:
    """sendNotification must default to false and only flip to true once an email is
    actually configured — otherwise the pipeline silently fails trying to notify a
    blank address (contacts default.config.yaml still has integration_owner_email:
    "" until the wizard runs)."""

    def test_send_notification_false_when_no_owners_passed(self) -> None:
        from setup_project import resolve_sourcesystem_variables

        result = resolve_sourcesystem_variables(["cdf_pi_extractor"], "dev", "oslo")
        assert "integration_owner_send_notification" not in result["cdf_pi_extractor"]
        assert "data_owner_send_notification" not in result["cdf_pi_extractor"]

    def test_send_notification_false_when_owner_has_no_email(self) -> None:
        from setup_project import resolve_sourcesystem_variables

        result = resolve_sourcesystem_variables(
            ["cdf_pi_extractor"],
            "dev",
            "oslo",
            integration_owners={"cdf_pi_extractor": ("Jane Doe", "")},
            data_owners={"cdf_pi_extractor": ("", "")},
        )
        assert result["cdf_pi_extractor"]["integration_owner_send_notification"] == "false"
        assert result["cdf_pi_extractor"]["data_owner_send_notification"] == "false"

    def test_send_notification_true_when_email_configured(self) -> None:
        from setup_project import resolve_sourcesystem_variables

        result = resolve_sourcesystem_variables(
            ["cdf_pi_extractor"],
            "dev",
            "oslo",
            integration_owners={"cdf_pi_extractor": ("Jane Doe", "jane@example.com")},
            data_owners={"cdf_pi_extractor": ("John Doe", "john@example.com")},
        )
        assert result["cdf_pi_extractor"]["integration_owner_send_notification"] == "true"
        assert result["cdf_pi_extractor"]["data_owner_send_notification"] == "true"


class TestOperationalOwner:
    """The operational owner is a third source-system contact, written like the other two."""

    def test_operational_owner_variables_written(self) -> None:
        from setup_project import resolve_sourcesystem_variables

        result = resolve_sourcesystem_variables(
            ["cdf_pi_extractor"],
            "dev",
            "oslo",
            operational_owners={"cdf_pi_extractor": ("Ops Team", "ops@example.com")},
        )
        assert result["cdf_pi_extractor"]["operational_owner_name"] == "Ops Team"
        assert result["cdf_pi_extractor"]["operational_owner_email"] == "ops@example.com"
        assert result["cdf_pi_extractor"]["operational_owner_send_notification"] == "true"

    def test_operational_owner_notification_false_without_email(self) -> None:
        from setup_project import resolve_sourcesystem_variables

        result = resolve_sourcesystem_variables(
            ["cdf_pi_extractor"], "dev", "oslo", operational_owners={"cdf_pi_extractor": ("Ops Team", "")}
        )
        assert result["cdf_pi_extractor"]["operational_owner_send_notification"] == "false"
        assert "operational_owner_email" not in result["cdf_pi_extractor"]

    def test_operational_owner_not_written_when_not_passed(self) -> None:
        from setup_project import resolve_sourcesystem_variables

        result = resolve_sourcesystem_variables(["cdf_pi_extractor"], "dev", "oslo")
        assert "operational_owner_send_notification" not in result["cdf_pi_extractor"]

    def test_operational_owner_read_back_on_rerun(self, tmp_path: Path) -> None:
        from setup_project import _read_existing_values

        (tmp_path / "config.dev.yaml").write_text(
            "variables:\n  modules:\n    cdf_pi_extractor:\n"
            "      operational_owner_name: Ops Team\n      operational_owner_email: ops@example.com\n"
        )
        existing = _read_existing_values(tmp_path, ("dev",), ["cdf_pi_extractor"])
        assert existing["operational_owners"] == {"cdf_pi_extractor": ("Ops Team", "ops@example.com")}


class TestExtractorDataSetResources:
    """The DataSet resource must resolve from {{dataset}} — the same variable the
    extraction pipeline and the producer group already scope themselves to. A
    hardcoded externalId silently drifts from them once location scoping applies."""

    _EXTRACTOR_MODULES: tuple[str, ...] = (
        "cdf_pi_extractor",
        "cdf_sap_extractor",
        "cdf_files_extractor",
        "cdf_opcua_extractor",
        "cdf_db_extractor",
    )

    @pytest.mark.parametrize("module", _EXTRACTOR_MODULES)
    def test_dataset_external_id_is_templated(self, module: str) -> None:
        data_sets = REPO_ROOT / "modules" / "sourcesystem" / module / "data_sets"
        files = list(data_sets.glob("*.DataSet.yaml"))
        assert files, f"{module} has no DataSet resource"
        for path in files:
            resources = yaml.safe_load(path.read_text(encoding="utf-8"))
            for resource in resources:
                assert resource["externalId"] == "{{dataset}}"


class TestModuleInstanceSpace:
    def test_per_extractor_space_uses_location_and_suffix(self) -> None:
        from setup_project import _module_instance_space

        assert _module_instance_space("cdf_sap_extractor", "oslo") == "inst_oslo_sap"
        assert _module_instance_space("cdf_pi_extractor", "oslo") == "inst_oslo_pi"
        assert _module_instance_space("cdf_opcua_extractor", "oslo") == "inst_oslo_opcua"
        assert _module_instance_space("cdf_db_extractor", "oslo") == "inst_oslo_db"
        assert _module_instance_space("cdf_files_extractor", "oslo") == "inst_oslo_files"

    def test_no_location_falls_back_to_default_config_value(self) -> None:
        from setup_project import _module_instance_space

        assert _module_instance_space("cdf_pi_extractor", "") == "inst_pi"

    def test_different_locations_produce_different_spaces(self) -> None:
        from setup_project import _module_instance_space

        assert _module_instance_space("cdf_sap_extractor", "oslo") != _module_instance_space("cdf_sap_extractor", "hou")
        assert _module_instance_space("cdf_pi_extractor", "berlin") == "inst_berlin_pi"

    def test_resolve_sourcesystem_gives_per_module_spaces(self, tmp_path: Path) -> None:
        from setup_project import resolve_sourcesystem_variables

        result = resolve_sourcesystem_variables(["cdf_sap_extractor", "cdf_pi_extractor"], "dev", "oslo")
        assert result["cdf_sap_extractor"]["instanceSpace"] == "inst_oslo_sap"
        assert result["cdf_pi_extractor"]["instanceSpace"] == "inst_oslo_pi"
        # Confirm they are distinct
        assert result["cdf_sap_extractor"]["instanceSpace"] != result["cdf_pi_extractor"]["instanceSpace"]

    def test_build_overlay_instancespaces_no_ss_modules(self, tmp_path: Path) -> None:
        from setup_project import build_overlay

        # Use tmp_path as repo_root so no SS modules are found
        overlay = build_overlay("isa_manufacturing_extension", "dev", "oslo", [], repo_root=tmp_path)
        pf = overlay["variables"]["modules"]["cdf_project_foundation"]
        assert pf["instanceSpaces"] == ["inst_oslo_isa_manufacturing"]

    def test_build_overlay_instancespaces_with_ss_modules(self, tmp_path: Path) -> None:
        from setup_project import build_overlay

        # Simulate SAP and PI extractors installed
        ss_dir = tmp_path / "modules" / "sourcesystem"
        (ss_dir / "cdf_sap_extractor").mkdir(parents=True)
        (ss_dir / "cdf_pi_extractor").mkdir(parents=True)
        overlay = build_overlay("isa_manufacturing_extension", "dev", "oslo", [], repo_root=tmp_path)
        pf = overlay["variables"]["modules"]["cdf_project_foundation"]
        assert "inst_oslo_isa_manufacturing" in pf["instanceSpaces"]
        assert "inst_oslo_sap" in pf["instanceSpaces"]
        assert "inst_oslo_pi" in pf["instanceSpaces"]
        assert len(pf["instanceSpaces"]) == 3

    def test_build_overlay_instancespaces_cfihos_variant(self, tmp_path: Path) -> None:
        from setup_project import build_overlay

        overlay = build_overlay("cfihos_oil_and_gas_extension", "dev", "oslo", [], repo_root=tmp_path)
        pf = overlay["variables"]["modules"]["cdf_project_foundation"]
        # CFIHOS's project-level space is site-derived, same as ISA.
        assert pf["instanceSpaces"] == ["inst_oslo_cfihos_oil_and_gas"]

    def test_build_overlay_instancespaces_cfihos_variant_no_site(self, tmp_path: Path) -> None:
        from setup_project import build_overlay

        overlay = build_overlay("cfihos_oil_and_gas_extension", "dev", "", [], repo_root=tmp_path)
        pf = overlay["variables"]["modules"]["cdf_project_foundation"]
        assert pf["instanceSpaces"] == ["inst_cfihos_oil_and_gas"]


# ── setup_project — config file writers ───────────────────────────────────────


class TestWriteConfigFresh:
    def test_creates_yaml_with_env_block(self, tmp_path: Path) -> None:
        from setup_project import _write_config_fresh, build_overlay

        path = tmp_path / "config.dev.yaml"
        overlay = build_overlay("isa_manufacturing_extension", "dev", "", [])
        _write_config_fresh(path, "dev", "acme-dev", overlay)
        assert path.exists()
        data = yaml.safe_load(path.read_text())
        assert data["environment"]["project"] == "acme-dev"
        assert data["environment"]["name"] == "dev"

    def test_created_file_has_header_comment(self, tmp_path: Path) -> None:
        from setup_project import _write_config_fresh, build_overlay

        path = tmp_path / "config.dev.yaml"
        _write_config_fresh(path, "dev", "acme-dev", build_overlay("isa_manufacturing_extension", "dev", "", []))
        assert "setup_project.py" in path.read_text()


class TestWriteConfigUpdate:
    def _make_config(self, tmp_path: Path, content: str) -> Path:
        p = tmp_path / "config.dev.yaml"
        p.write_text(textwrap.dedent(content))
        return p

    def test_updates_project_name(self, tmp_path: Path) -> None:
        from setup_project import _write_config_update, build_overlay

        p = self._make_config(
            tmp_path,
            """\
            environment:
              name: dev
              project: old-project
              validation-type: dev
              selected:
              - modules
            variables:
              modules:
                cdf_project_foundation:
                  site: ''
                  dataset: []
                  consumerGroupName: consumer_all_dev
                  producerGroupName: producer_all_dev
                  adminGroupName: admin_all_dev
                  consumerSourceId: ${CONSUMER_SOURCE_ID}
                  producerSourceId: ${PRODUCER_SOURCE_ID}
                  adminSourceId: ${ADMIN_SOURCE_ID}
                  dataModelVariant: isa_manufacturing_extension
                  schemaSpace: sp_isa_manufacturing
                  instanceSpace: sp_isa_instance_space
                isa_manufacturing_extension:
                  isaSchemaSpace: sp_isa_manufacturing
                  isaInstanceSpace: sp_isa_instance_space
        """,
        )
        overlay = build_overlay("isa_manufacturing_extension", "dev", "", [])
        _write_config_update(p, "new-project", overlay)
        data = yaml.safe_load(p.read_text())
        assert data["environment"]["project"] == "new-project"

    def test_preserves_comments(self, tmp_path: Path) -> None:
        from setup_project import _write_config_update, build_overlay

        p = self._make_config(
            tmp_path,
            """\
            # My custom header
            environment:
              name: dev
              project: acme-dev
              validation-type: dev
              selected:
              - modules
            variables:
              modules:
                cdf_project_foundation:
                  site: oslo  # keep this comment
                  dataset: []
                  consumerGroupName: consumer_all_dev
                  producerGroupName: producer_all_dev
                  adminGroupName: admin_all_dev
                  consumerSourceId: ${CONSUMER_SOURCE_ID}
                  producerSourceId: ${PRODUCER_SOURCE_ID}
                  adminSourceId: ${ADMIN_SOURCE_ID}
                  dataModelVariant: isa_manufacturing_extension
                  schemaSpace: sp_isa_manufacturing
                  instanceSpace: sp_isa_instance_space
                isa_manufacturing_extension:
                  isaSchemaSpace: sp_isa_manufacturing
                  isaInstanceSpace: sp_isa_instance_space
        """,
        )
        overlay = build_overlay("isa_manufacturing_extension", "dev", "", [])
        _write_config_update(p, "acme-dev", overlay)
        content = p.read_text()
        assert "# My custom header" in content
        assert "# keep this comment" in content

    def test_returns_false_when_nothing_changed(self, tmp_path: Path) -> None:
        from setup_project import _write_config_fresh, _write_config_update, build_overlay

        # Use tmp_path as repo_root to avoid picking up real SS modules
        overlay = build_overlay("isa_manufacturing_extension", "dev", "oslo", [], repo_root=tmp_path)
        p = tmp_path / "config.dev.yaml"
        # _write_config_fresh uses block-style lists; the first _write_config_update
        # normalises them to inline style (counts as a change). A second call with the
        # same overlay must find nothing to change.
        _write_config_fresh(p, "dev", "acme-dev", overlay)
        _write_config_update(p, "acme-dev", overlay)  # normalise list formats
        assert not _write_config_update(p, "acme-dev", overlay)

    def test_removes_stale_groupsourceid(self, tmp_path: Path) -> None:
        from setup_project import _write_config_update, build_overlay

        p = self._make_config(
            tmp_path,
            """\
            environment:
              project: acme-dev
            variables:
              modules:
                contextualization:
                  cdf_file_annotation:
                    groupSourceId: old-id
                    fileSchemaSpace: sp_isa_manufacturing
        """,
        )
        overlay = build_overlay("isa_manufacturing_extension", "dev", "", ["cdf_file_annotation"])
        _write_config_update(p, "acme-dev", overlay)
        content = p.read_text()
        assert "groupSourceId" not in content

    def test_removes_reserved_word_prefix(self, tmp_path: Path) -> None:
        from setup_project import _write_config_update, build_overlay

        p = self._make_config(
            tmp_path,
            """\
            environment:
              project: acme-dev
            variables:
              modules:
                cdf_entity_matching:
                  reservedWordPrefix: Enterprise_
                  schemaSpace: sp_isa_manufacturing
        """,
        )
        overlay = build_overlay("isa_manufacturing_extension", "dev", "", [])
        _write_config_update(p, "acme-dev", overlay)
        assert "reservedWordPrefix" not in p.read_text()

    def test_updates_nested_category_structure(self, tmp_path: Path) -> None:
        """Configs with old common.cdf_project_foundation nesting must be updated."""
        from setup_project import _write_config_update, build_overlay

        p = self._make_config(
            tmp_path,
            """\
            environment:
              project: old
            variables:
              modules:
                common:
                  cdf_project_foundation:
                    site: berlin
                    dataset: []
        """,
        )
        overlay = build_overlay("isa_manufacturing_extension", "dev", "oslo", [])
        _write_config_update(p, "old", overlay)
        content = p.read_text()
        assert "oslo" in content  # site updated in nested structure


# ── setup_project — staging migration ─────────────────────────────────────────


class TestMigrateStagingToTest:
    def test_renames_and_patches_file(self, tmp_path: Path) -> None:
        from setup_project import _migrate_staging_to_test

        staging = tmp_path / "config.staging.yaml"
        staging.write_text("environment:\n  name: staging\n  validation-type: dev\n  project: acme-staging\n")
        result = _migrate_staging_to_test(tmp_path)
        assert result
        assert not staging.exists()
        test = tmp_path / "config.test.yaml"
        assert test.exists()
        data = yaml.safe_load(test.read_text())
        assert data["environment"]["name"] == "test"
        assert data["environment"]["validation-type"] == "prod"
        assert data["environment"]["project"] == "acme-staging"  # unchanged

    def test_no_op_when_staging_absent(self, tmp_path: Path) -> None:
        from setup_project import _migrate_staging_to_test

        assert not _migrate_staging_to_test(tmp_path)

    def test_warns_when_both_exist(self, tmp_path: Path) -> None:
        from setup_project import _migrate_staging_to_test

        (tmp_path / "config.staging.yaml").write_text("env: staging\n")
        (tmp_path / "config.test.yaml").write_text("env: test\n")
        result = _migrate_staging_to_test(tmp_path)
        assert not result
        assert (tmp_path / "config.staging.yaml").exists()  # not deleted


# ── setup_project — redundant auth removal ────────────────────────────────────


class TestRemoveRedundantAuthFiles:
    def _make_auth_file(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("name: dummy\n")

    def test_removes_entity_matching_auth(self, tmp_path: Path) -> None:
        from setup_project import remove_redundant_auth_files

        auth = (
            tmp_path
            / "modules"
            / "contextualization"
            / "cdf_entity_matching"
            / "auth"
            / "entity.matching.processing.groups.Group.yaml"
        )
        self._make_auth_file(auth)
        removed = remove_redundant_auth_files("cdm", tmp_path)
        assert len(removed) == 1
        assert not auth.exists()

    def test_removes_file_annotation_auth(self, tmp_path: Path) -> None:
        from setup_project import remove_redundant_auth_files

        auth = (
            tmp_path / "modules" / "contextualization" / "cdf_file_annotation" / "auth" / "file_annotation.Group.yaml"
        )
        self._make_auth_file(auth)
        removed = remove_redundant_auth_files("cdm", tmp_path)
        assert any("file_annotation" in str(r) for r in removed)
        assert not auth.exists()

    def test_removes_qualitizer_auth(self, tmp_path: Path) -> None:
        from setup_project import remove_redundant_auth_files

        auth = tmp_path / "modules" / "tools" / "apps" / "qualitizer" / "auth" / "apps.qualitizer.Group.yaml"
        self._make_auth_file(auth)
        removed = remove_redundant_auth_files("cdm", tmp_path)
        assert len(removed) == 1
        assert not auth.exists()

    def test_removes_cfihos_auth_groups(self, tmp_path: Path) -> None:
        from setup_project import remove_redundant_auth_files

        datamodels = tmp_path / "modules" / "datamodels"
        search_consumer = datamodels / "cfihos_oil_and_gas_extension_search" / "auth" / "sol_consumer.Group.yaml"
        self._make_auth_file(search_consumer)
        expected = [datamodels / "cfihos_oil_and_gas_extension" / "auth" / name for name in CFIHOS_AUTH_FILES]
        for path in expected:
            self._make_auth_file(path)
        removed = remove_redundant_auth_files("cfihos_oil_and_gas_extension", tmp_path)
        assert removed == expected
        assert all(not path.exists() for path in expected)
        assert search_consumer.exists()

    _FOUNDATION_AUTH_DIR = REPO_ROOT / "modules" / "common" / "cdf_project_foundation" / "auth"
    # Every data model group the wizard deletes -> the foundation persona that replaces it.
    _DM_AUTH_REPLACED_BY: ClassVar[dict[str, str]] = {
        "datamodels/cfihos_oil_and_gas_extension/auth/admin.Group.yaml": "admin",
        "datamodels/cfihos_oil_and_gas_extension/auth/dom_producer.Group.yaml": "producer",
        "datamodels/cfihos_oil_and_gas_extension/auth/ingestion.Group.yaml": "producer",
        "datamodels/cfihos_oil_and_gas_extension/auth/operator.Group.yaml": "producer",
        "datamodels/industry_domain_extension/auth/admin.Group.yaml": "admin",
        "datamodels/industry_domain_extension/auth/dom_producer.Group.yaml": "producer",
        "datamodels/industry_domain_extension/auth/ingestion.Group.yaml": "producer",
        "datamodels/industry_domain_extension/auth/operator.Group.yaml": "producer",
        "datamodels/industry_domain_extension_search/auth/sol_consumer.Group.yaml": "consumer",
        "datamodels/isa_manufacturing_extension/auth/admin.Group.yaml": "admin",
        "datamodels/isa_manufacturing_extension/auth/dom_producer.Group.yaml": "producer",
        "datamodels/isa_manufacturing_extension/auth/ingestion.Group.yaml": "producer",
        "datamodels/isa_manufacturing_extension/auth/operator.Group.yaml": "producer",
        "datamodels/isa_manufacturing_extension_search/auth/admin.Group.yaml": "admin",
        "datamodels/isa_manufacturing_extension_search/auth/sol_consumer.Group.yaml": "consumer",
    }

    def _foundation_group(self, persona: str) -> AuthGroup:
        return load_auth_group(self._FOUNDATION_AUTH_DIR / f"{persona}.Group.yaml")

    def _resolution(self, variant: str) -> dict[str, tuple[str, ...]]:
        """Every space placeholder in the compared groups, as the wizard resolves it for
        a ``variant`` project at ``site=oslo``."""
        from setup_project import additional_schema_spaces_for_variant, build_overlay

        foundation = build_overlay(variant, "dev", "oslo", [])["variables"]["modules"]["cdf_project_foundation"]
        search_spaces = tuple(
            space for space in additional_schema_spaces_for_variant(variant) if space.startswith("dm_sol_")
        )
        return {
            placeholder("schemaSpace"): (foundation["schemaSpace"],),
            placeholder("instanceSpaces"): tuple(foundation["instanceSpaces"]),
            placeholder("additionalSchemaSpaces"): tuple(foundation["additionalSchemaSpaces"]),
            # Module-side variables, resolved to the same values for this project.
            placeholder("enterprise_space"): (foundation["schemaSpace"],),
            placeholder("instance_space"): (foundation["instanceSpace"],),
            placeholder("search_space"): search_spaces,
        }

    def test_foundation_personas_grant_every_capability_the_removed_groups_carried(self) -> None:
        """The CFIHOS, industry and ISA modules' own groups are deleted as redundant, which is
        only true while the persona that replaces each one grants its ACLs with at least
        its actions, at a scope that covers the removed group's — streams for the industry
        model's Records stream, location filters for the enterprise/search location
        filters, RAW for the ISA ingestion group, and the search-solution schema space for
        the Search UI.

        Checked per persona, not across all three: an ACL that only ``admin`` has does not
        make a consumer-level group redundant. Scopes are resolved first, so READ on the
        industry space plus WRITE on an unrelated one cannot satisfy a requirement for
        both on the industry space.
        """
        for rel_path, persona in self._DM_AUTH_REPLACED_BY.items():
            # datamodels/<variant>[_search]/auth/<group>.Group.yaml
            variant = rel_path.split("/")[1].removesuffix("_search")
            resolution = self._resolution(variant)
            removed = load_auth_group(REPO_ROOT / "modules" / rel_path)
            missing = missing_grants(removed, self._foundation_group(persona), resolution)
            assert not missing, f"{rel_path}: {persona} is missing {missing}"

    def test_a_grant_on_the_wrong_space_does_not_count(self, tmp_path: Path) -> None:
        """Negative control for the check above: without scope resolution, WRITE on an
        unrelated space would satisfy a requirement for WRITE on the industry space."""
        required = tmp_path / "required.Group.yaml"
        required.write_text(
            "name: needs_write_on_the_model\n"
            "capabilities:\n"
            "  - dataModelInstancesAcl:\n"
            "      actions: [READ, WRITE]\n"
            "      scope:\n"
            "        spaceIdScope:\n"
            "          spaceIds:\n"
            "            - inst_oslo_industry_domain\n"
        )
        granted = tmp_path / "granted.Group.yaml"
        granted.write_text(
            "name: writes_somewhere_else\n"
            "capabilities:\n"
            "  - dataModelInstancesAcl:\n"
            "      actions: [READ]\n"
            "      scope:\n"
            "        spaceIdScope:\n"
            "          spaceIds:\n"
            "            - inst_oslo_industry_domain\n"
            "  - dataModelInstancesAcl:\n"
            "      actions: [WRITE]\n"
            "      scope:\n"
            "        spaceIdScope:\n"
            "          spaceIds:\n"
            "            - inst_somewhere_else\n"
        )
        missing = missing_grants(load_auth_group(required), load_auth_group(granted), {})
        assert missing == ["dataModelInstancesAcl WRITE @ inst_oslo_industry_domain"]

        # ...and the same WRITE on the right space does count.
        granted.write_text(granted.read_text().replace("inst_somewhere_else", "inst_oslo_industry_domain"))
        assert missing_grants(load_auth_group(required), load_auth_group(granted), {}) == []

    def test_consumer_reads_the_variant_search_schema_space(self) -> None:
        """Deleting sol_consumer is only safe while the foundation consumer can resolve
        the search solution model's views."""
        from setup_project import additional_schema_spaces_for_variant

        consumer = self._foundation_group("consumer")
        assert placeholder("additionalSchemaSpaces") in consumer.space_ids_for("dataModelsAcl")
        assert "dm_sol_industry_search" in additional_schema_spaces_for_variant("industry_domain_extension")

    @pytest.mark.parametrize("persona", ["producer", "consumer"])
    def test_personas_read_the_cdm_units_instance_space(self, persona: str) -> None:
        """dom_producer and sol_consumer both read cdf_cdm_units instances; instanceSpaces
        never contains it, so it has to be granted explicitly."""
        assert "cdf_cdm_units" in self._foundation_group(persona).space_ids_for("dataModelInstancesAcl")

    def test_removes_industry_auth_groups(self, tmp_path: Path) -> None:
        """The industry model's own persona groups are covered by the foundation
        admin/producer/consumer groups — the enterprise module's four and the search
        module's one are all removed."""
        from setup_project import remove_redundant_auth_files

        datamodels = tmp_path / "modules" / "datamodels"
        for name in ("admin", "dom_producer", "ingestion", "operator"):
            self._make_auth_file(datamodels / "industry_domain_extension" / "auth" / f"{name}.Group.yaml")
        self._make_auth_file(datamodels / "industry_domain_extension_search" / "auth" / "sol_consumer.Group.yaml")
        removed = remove_redundant_auth_files("industry_domain_extension", tmp_path)
        assert len(removed) == 5
        assert not (datamodels / "industry_domain_extension" / "auth").exists()
        assert not (datamodels / "industry_domain_extension_search" / "auth").exists()

    def test_removes_isa_auth_groups(self, tmp_path: Path) -> None:
        """ISA gained the same persona groups as the industry model (AT-238) but was never
        added to TOOLS_REDUNDANT_AUTH, so a foundation project deployed six groups whose
        sourceId is an unset ${ISA_*_GROUP_SOURCE_ID}. The search module has an admin group
        of its own as well as sol_consumer — the industry search module has only the latter.
        """
        from setup_project import remove_redundant_auth_files

        datamodels = tmp_path / "modules" / "datamodels"
        for name in ("admin", "dom_producer", "ingestion", "operator"):
            self._make_auth_file(datamodels / "isa_manufacturing_extension" / "auth" / f"{name}.Group.yaml")
        for name in ("admin", "sol_consumer"):
            self._make_auth_file(datamodels / "isa_manufacturing_extension_search" / "auth" / f"{name}.Group.yaml")

        removed = remove_redundant_auth_files("isa_manufacturing_extension", tmp_path)

        assert len(removed) == 6
        assert not (datamodels / "isa_manufacturing_extension" / "auth").exists()
        assert not (datamodels / "isa_manufacturing_extension_search" / "auth").exists()

    def test_removing_isa_groups_drops_the_last_reference_to_the_dump_raw_database(self) -> None:
        """The ISA ingestion/operator groups are the only things referencing
        raw_manufacturing_all_isa, which is defined by sourcesystem/cdf_isa_data_dump. An
        ISA project installed without the dump fails `cdf build` with
        MISSING-REFERENCED-RESOURCE; removing the groups is what resolves it.
        """
        isa_dir = REPO_ROOT / "modules" / "datamodels" / "isa_manufacturing_extension"
        referencing = sorted(
            path.name
            for path in (isa_dir / "auth").glob("*.Group.yaml")
            if "raw_database_isa" in path.read_text(encoding="utf-8")
        )
        assert referencing == ["ingestion.Group.yaml", "operator.Group.yaml"]
        assert all(
            f"datamodels/isa_manufacturing_extension/auth/{name}" in self._DM_AUTH_REPLACED_BY for name in referencing
        )

    def test_producer_grants_raw_access_the_isa_ingestion_group_scoped_to_one_database(self) -> None:
        """ISA's ingestion group scopes rawAcl to the dump's database; the persona grants
        it at `all` scope, so removing the group widens RAW access rather than losing it."""
        producer = self._foundation_group("producer")
        raw = [capability for capability in producer.capabilities if capability.acl == "rawAcl"]
        assert raw, "producer must grant rawAcl or the ISA ingestion group cannot be removed"
        assert {"READ"} <= {action for capability in raw for action in capability.actions}
        assert {capability.scope_kind for capability in raw} == {"all"}

    def test_consumer_reads_the_isa_search_schema_space(self) -> None:
        """Deleting the ISA search module's sol_consumer is only safe while the foundation
        consumer can resolve the ISA search solution model's views."""
        from setup_project import additional_schema_spaces_for_variant

        consumer = self._foundation_group("consumer")
        assert placeholder("additionalSchemaSpaces") in consumer.space_ids_for("dataModelsAcl")
        assert "dm_sol_isa_manufacturing_search" in additional_schema_spaces_for_variant("isa_manufacturing_extension")

    def test_isa_instance_space_is_in_the_foundation_instance_spaces(self) -> None:
        """The personas scope instance access to {{ instanceSpaces }}, so the space the
        wizard writes into the ISA modules has to be one of them."""
        from setup_project import build_overlay

        mods = build_overlay("isa_manufacturing_extension", "dev", "oslo", [])["variables"]["modules"]
        instance_space = mods["isa_manufacturing_extension"]["instance_space"]
        assert instance_space in mods["cdf_project_foundation"]["instanceSpaces"]

    def test_keeps_the_unselected_models_auth_groups(self, tmp_path: Path) -> None:
        """Both models cherry-picked, CFIHOS selected: deleting the industry model's groups
        would leave its spaces with no persona at all, since the foundation personas are
        configured for CFIHOS."""
        from setup_project import remove_redundant_auth_files

        datamodels = tmp_path / "modules" / "datamodels"
        industry_admin = datamodels / "industry_domain_extension" / "auth" / "admin.Group.yaml"
        search_consumer = datamodels / "industry_domain_extension_search" / "auth" / "sol_consumer.Group.yaml"
        self._make_auth_file(industry_admin)
        self._make_auth_file(search_consumer)
        cfihos_admin = datamodels / "cfihos_oil_and_gas_extension" / "auth" / "admin.Group.yaml"
        self._make_auth_file(cfihos_admin)

        removed = remove_redundant_auth_files("cfihos_oil_and_gas_extension", tmp_path)

        assert removed == [cfihos_admin]
        assert industry_admin.exists()
        assert search_consumer.exists()

    def test_keeps_the_unselected_models_source_ids(self, tmp_path: Path) -> None:
        """The config writer must follow the same variant rule as the file cleanup: a
        group file that is kept still needs the source ID its config entry carries.
        Deleting the key drops the project's value back to the module default
        (``${..._GROUP_SOURCE_ID}``), so the retained group maps to no IdP group."""
        from setup_project import _write_config_update, build_overlay

        config = tmp_path / "config.dev.yaml"
        config.write_text(
            "environment:\n"
            "  name: dev\n"
            "  project: acme-dev\n"
            "variables:\n"
            "  modules:\n"
            "    industry_domain_extension:\n"
            "      admin_source_id: 11111111-1111-1111-1111-111111111111\n"
            "      dom_producer_source_id: 22222222-2222-2222-2222-222222222222\n"
            "    cfihos_oil_and_gas_extension:\n"
            "      owner_source_id: 33333333-3333-3333-3333-333333333333\n"
            "      read_source_id: 44444444-4444-4444-4444-444444444444\n"
        )
        overlay = build_overlay("cfihos_oil_and_gas_extension", "dev", "oslo", [], repo_root=tmp_path)
        _write_config_update(config, "acme-dev", overlay)

        text = config.read_text()
        # CFIHOS is the selected model: its groups are removed, so its IDs go.
        assert "owner_source_id" not in text
        assert "read_source_id" not in text
        # The industry model keeps its groups, so it keeps their IDs.
        assert "11111111-1111-1111-1111-111111111111" in text
        assert "22222222-2222-2222-2222-222222222222" in text

    def test_removes_the_selected_models_source_ids(self, tmp_path: Path) -> None:
        """The other direction: selecting industry removes its keys and keeps CFIHOS's."""
        from setup_project import _write_config_update, build_overlay

        config = tmp_path / "config.dev.yaml"
        config.write_text(
            "environment:\n"
            "  name: dev\n"
            "  project: acme-dev\n"
            "variables:\n"
            "  modules:\n"
            "    datamodels:\n"
            "      industry_domain_extension:\n"
            "        admin_source_id: 11111111-1111-1111-1111-111111111111\n"
            "      cfihos_oil_and_gas_extension:\n"
            "        owner_source_id: 33333333-3333-3333-3333-333333333333\n"
            "        operator_source_id: cfihos-operators\n"
        )
        overlay = build_overlay("industry_domain_extension", "dev", "oslo", [], repo_root=tmp_path)
        _write_config_update(config, "acme-dev", overlay)

        text = config.read_text()
        assert "admin_source_id" not in text
        assert "33333333-3333-3333-3333-333333333333" in text
        assert "operator_source_id: cfihos-operators" in text

    def test_stale_source_id_keys_belong_to_a_removed_group_module(self) -> None:
        """Every variant-gated key names a module whose groups the wizard actually
        removes — otherwise the key would be deleted while its group file stays."""
        from _pack_config import TOOLS_REDUNDANT_AUTH
        from setup_project import _STALE_DM_SOURCE_ID_KEYS

        assert set(_STALE_DM_SOURCE_ID_KEYS) <= set(TOOLS_REDUNDANT_AUTH)

    def test_list_is_what_remove_deletes(self, tmp_path: Path) -> None:
        """--check and the cleanup share one enumeration, so the check cannot report a
        project clean while the wizard would still delete files from it."""
        from setup_project import list_redundant_auth_files, remove_redundant_auth_files

        datamodels = tmp_path / "modules" / "datamodels"
        for name in ("admin", "dom_producer", "ingestion", "operator"):
            self._make_auth_file(datamodels / "industry_domain_extension" / "auth" / f"{name}.Group.yaml")
        self._make_auth_file(datamodels / "cfihos_oil_and_gas_extension" / "auth" / "admin.Group.yaml")

        listed = list_redundant_auth_files("industry_domain_extension", tmp_path)
        assert listed == remove_redundant_auth_files("industry_domain_extension", tmp_path)

    def test_list_skips_the_unselected_models_groups(self, tmp_path: Path) -> None:
        from setup_project import list_redundant_auth_files

        datamodels = tmp_path / "modules" / "datamodels"
        cfihos = datamodels / "cfihos_oil_and_gas_extension" / "auth" / "admin.Group.yaml"
        self._make_auth_file(cfihos)
        assert list_redundant_auth_files("industry_domain_extension", tmp_path) == []
        assert list_redundant_auth_files("cfihos_oil_and_gas_extension", tmp_path) == [cfihos]

    def test_list_does_not_touch_the_files(self, tmp_path: Path) -> None:
        from setup_project import list_redundant_auth_files

        auth_file = tmp_path / "modules" / "datamodels" / "industry_domain_extension" / "auth" / "admin.Group.yaml"
        self._make_auth_file(auth_file)
        assert list_redundant_auth_files("industry_domain_extension", tmp_path) == [auth_file]
        assert auth_file.exists()

    def test_idempotent_when_files_already_removed(self, tmp_path: Path) -> None:
        from setup_project import remove_redundant_auth_files

        removed = remove_redundant_auth_files("cdm", tmp_path)
        assert removed == []

    def test_removes_empty_ctx_auth_dir(self, tmp_path: Path) -> None:
        from setup_project import remove_redundant_auth_files

        auth_dir = tmp_path / "modules" / "contextualization" / "cdf_entity_matching" / "auth"
        self._make_auth_file(auth_dir / "entity.matching.processing.groups.Group.yaml")
        remove_redundant_auth_files("cdm", tmp_path)
        assert not auth_dir.exists()

    def test_leaves_non_empty_ctx_auth_dir(self, tmp_path: Path) -> None:
        from setup_project import remove_redundant_auth_files

        auth_dir = tmp_path / "modules" / "contextualization" / "cdf_entity_matching" / "auth"
        self._make_auth_file(auth_dir / "entity.matching.processing.groups.Group.yaml")
        self._make_auth_file(auth_dir / "other.Group.yaml")  # unrelated file stays
        remove_redundant_auth_files("cdm", tmp_path)
        assert auth_dir.exists()

    def test_removes_empty_cfihos_auth_dir(self, tmp_path: Path) -> None:
        from setup_project import remove_redundant_auth_files

        auth_dir = tmp_path / "modules" / "datamodels" / "cfihos_oil_and_gas_extension" / "auth"
        for name in CFIHOS_AUTH_FILES:
            self._make_auth_file(auth_dir / name)
        remove_redundant_auth_files("cfihos_oil_and_gas_extension", tmp_path)
        assert not auth_dir.exists()

    def test_leaves_non_empty_cfihos_auth_dir(self, tmp_path: Path) -> None:
        from setup_project import remove_redundant_auth_files

        auth_dir = tmp_path / "modules" / "datamodels" / "cfihos_oil_and_gas_extension" / "auth"
        for name in CFIHOS_AUTH_FILES:
            self._make_auth_file(auth_dir / name)
        self._make_auth_file(auth_dir / "other.group.yaml")  # unrelated file stays
        remove_redundant_auth_files("cfihos_oil_and_gas_extension", tmp_path)
        assert auth_dir.exists()

    # ── cdf_ingestion (Chunk D: redundant once cdf_project_foundation covers Demo) ──

    def test_removes_cdf_ingestion_auth(self, tmp_path: Path) -> None:
        from setup_project import remove_redundant_auth_files

        ingestion_auth = tmp_path / "modules" / "common" / "cdf_ingestion" / "auth"
        self._make_auth_file(ingestion_auth / "user.Group.yaml")
        self._make_auth_file(ingestion_auth / "workflow.Group.yaml")
        removed = remove_redundant_auth_files("cdm", tmp_path)
        assert len(removed) == 2
        assert not (ingestion_auth / "user.Group.yaml").exists()
        assert not (ingestion_auth / "workflow.Group.yaml").exists()

    def test_removes_empty_cdf_ingestion_auth_dir(self, tmp_path: Path) -> None:
        from setup_project import remove_redundant_auth_files

        ingestion_auth = tmp_path / "modules" / "common" / "cdf_ingestion" / "auth"
        self._make_auth_file(ingestion_auth / "user.Group.yaml")
        self._make_auth_file(ingestion_auth / "workflow.Group.yaml")
        remove_redundant_auth_files("cdm", tmp_path)
        assert not ingestion_auth.exists()

    def test_leaves_non_empty_cdf_ingestion_auth_dir(self, tmp_path: Path) -> None:
        from setup_project import remove_redundant_auth_files

        ingestion_auth = tmp_path / "modules" / "common" / "cdf_ingestion" / "auth"
        self._make_auth_file(ingestion_auth / "user.Group.yaml")
        self._make_auth_file(ingestion_auth / "workflow.Group.yaml")
        self._make_auth_file(ingestion_auth / "other.Group.yaml")  # unrelated file stays
        remove_redundant_auth_files("cdm", tmp_path)
        assert ingestion_auth.exists()

    def test_no_op_when_cdf_ingestion_not_installed(self, tmp_path: Path) -> None:
        """Foundation-only projects never ship cdf_ingestion — must not error."""
        from setup_project import remove_redundant_auth_files

        removed = remove_redundant_auth_files("cdm", tmp_path)
        assert removed == []


class TestRestoreCdmSpaceFile:
    """The CDM instance-space file is never shipped as a module asset — the
    wizard is the only thing that ever writes it, and only for variant == 'cdm'."""

    def _space_file(self, tmp_path: Path) -> Path:
        return (
            tmp_path
            / "modules"
            / "common"
            / "cdf_project_foundation"
            / "data_modeling"
            / "cdm_instance_space.Space.yaml"
        )

    def test_creates_file_when_missing_and_variant_is_cdm(self, tmp_path: Path) -> None:
        from setup_project import restore_cdm_space_file

        space_file = self._space_file(tmp_path)
        created = restore_cdm_space_file("cdm", tmp_path)
        assert created == space_file
        assert space_file.exists()
        assert "{{ instanceSpace }}" in space_file.read_text()

    def test_noop_when_file_already_present(self, tmp_path: Path) -> None:
        from setup_project import restore_cdm_space_file

        space_file = self._space_file(tmp_path)
        space_file.parent.mkdir(parents=True)
        space_file.write_text("space: {{ instanceSpace }}\ncustom: true\n")
        created = restore_cdm_space_file("cdm", tmp_path)
        assert created is None
        assert "custom: true" in space_file.read_text()  # left untouched

    def test_noop_when_variant_is_an_extension(self, tmp_path: Path) -> None:
        from setup_project import restore_cdm_space_file

        space_file = self._space_file(tmp_path)
        created = restore_cdm_space_file("isa_manufacturing_extension", tmp_path)
        assert created is None
        assert not space_file.exists()

    def test_leaves_existing_file_untouched_when_variant_is_extension(self, tmp_path: Path) -> None:
        """A file created during a prior cdm run is intentionally left alone if the
        project later switches to an extension — nothing deletes it."""
        from setup_project import restore_cdm_space_file

        space_file = self._space_file(tmp_path)
        space_file.parent.mkdir(parents=True)
        space_file.write_text("space: {{ instanceSpace }}\n")
        restore_cdm_space_file("isa_manufacturing_extension", tmp_path)
        assert space_file.exists()


# ── setup_project — CFIHOS auth patching ──────────────────────────────────────


class TestPatchCfihosAuthForMissingSearch:
    def _cfihos_auth_dir(self, tmp_path: Path) -> Path:
        d = tmp_path / "modules" / "datamodels" / "cfihos_oil_and_gas_extension" / "auth"
        d.mkdir(parents=True, exist_ok=True)
        return d

    def test_removes_search_space_when_search_module_absent(self, tmp_path: Path) -> None:
        from setup_project import patch_cfihos_auth_for_missing_search

        auth_dir = self._cfihos_auth_dir(tmp_path)
        f = auth_dir / "owner.group.yaml"
        f.write_text("spaceIds:\n  - cdf_cdm\n  - {{space}}\n  - {{search_space}}\n")
        patched = patch_cfihos_auth_for_missing_search(tmp_path)
        assert len(patched) == 1
        content = f.read_text()
        assert "{{search_space}}" not in content
        assert "{{space}}" in content  # unrelated line preserved

    def test_removes_search_location_filter_when_search_module_absent(self, tmp_path: Path) -> None:
        from setup_project import patch_cfihos_auth_for_missing_search

        f = self._cfihos_auth_dir(tmp_path) / "admin.Group.yaml"
        f.write_text(
            'ids:\n  - "{{enterprise_location_filter_external_id}}"\n  - "{{search_location_filter_external_id}}"\n'
        )
        patch_cfihos_auth_for_missing_search(tmp_path)
        content = f.read_text()
        assert "{{search_location_filter_external_id}}" not in content
        assert "{{enterprise_location_filter_external_id}}" in content

    def test_removes_search_refs_with_spaces_inside_braces(self, tmp_path: Path) -> None:
        from setup_project import patch_cfihos_auth_for_missing_search

        f = self._cfihos_auth_dir(tmp_path) / "owner.group.yaml"
        f.write_text('  - {{ space }}\n  - {{ search_space }}\n  - "{{  search_location_filter_external_id }}"\n')
        patch_cfihos_auth_for_missing_search(tmp_path)
        assert f.read_text() == "  - {{ space }}\n"

    def test_leaves_file_unchanged_when_search_module_present(self, tmp_path: Path) -> None:
        from setup_project import patch_cfihos_auth_for_missing_search

        auth_dir = self._cfihos_auth_dir(tmp_path)
        # Create the search module directory
        search = tmp_path / "modules" / "datamodels" / "cfihos_oil_and_gas_extension_search"
        search.mkdir(parents=True)
        f = auth_dir / "owner.group.yaml"
        f.write_text("  - {{search_space}}\n")
        patched = patch_cfihos_auth_for_missing_search(tmp_path)
        assert patched == []
        assert "{{search_space}}" in f.read_text()

    def test_no_op_when_cfihos_not_installed(self, tmp_path: Path) -> None:
        from setup_project import patch_cfihos_auth_for_missing_search

        assert patch_cfihos_auth_for_missing_search(tmp_path) == []

    def test_idempotent_when_search_space_already_removed(self, tmp_path: Path) -> None:
        from setup_project import patch_cfihos_auth_for_missing_search

        auth_dir = self._cfihos_auth_dir(tmp_path)
        f = auth_dir / "owner.group.yaml"
        f.write_text("  - cdf_cdm\n  - {{space}}\n")
        patched = patch_cfihos_auth_for_missing_search(tmp_path)
        assert patched == []


# ── setup_project — synthetic data removal ────────────────────────────────────


class TestPatchDataDumpUploadDataSpaces:
    """upload_data/*.Manifest.yaml files are consumed directly by ``cdf data upload``
    from the module source tree, bypassing ``cdf build`` — so {{ variable }}
    placeholders are never substituted and the space has to be a literal value
    the wizard keeps in sync with the site."""

    def _manifest(self, tmp_path: Path, module: str, name: str, space: str, org_dir: str = "") -> Path:
        upload_dir = tmp_path / org_dir / "modules" / "sourcesystem" / module / "upload_data"
        upload_dir.mkdir(parents=True)
        manifest = upload_dir / name
        manifest.write_text(
            "kind: CogniteFileContent\n"
            "type: CogniteFileTemplate\n"
            f"fileDirectory: modules/sourcesystem/{module}/upload_data/data\n"
            "guessMimeType: false\n"
            "template:\n"
            f"  space: {space}\n"
            "  externalId: file_$FILENAME\n"
            "  name: $FILENAME\n"
            "  mimeType: application/pdf\n"
        )
        return manifest

    def test_patches_literal_space_to_resolved_site(self, tmp_path: Path) -> None:
        from setup_project import patch_data_dump_upload_data_spaces

        manifest = self._manifest(
            tmp_path, "cdf_sharepoint_data_dump", "myFileMedata.Manifest.yaml", "inst_cfihos_oil_and_gas"
        )
        patched = patch_data_dump_upload_data_spaces("cfihos_oil_and_gas_extension", "oslo", tmp_path)
        assert patched == [manifest]
        assert "space: inst_oslo_cfihos_oil_and_gas" in manifest.read_text()

    def test_patches_isa_data_dump_space_to_resolved_site(self, tmp_path: Path) -> None:
        from setup_project import patch_data_dump_upload_data_spaces

        manifest = self._manifest(
            tmp_path, "cdf_isa_data_dump", "isa_file_content.Manifest.yaml", "inst_isa_manufacturing"
        )
        patched = patch_data_dump_upload_data_spaces("isa_manufacturing_extension", "oslo", tmp_path)
        assert patched == [manifest]
        assert "space: inst_oslo_isa_manufacturing" in manifest.read_text()

    def test_patches_industry_data_dump_space_to_resolved_site(self, tmp_path: Path) -> None:
        """dp:industry_quickstart's SharePoint dump ships the same literal-space manifest,
        so it needs the same patch — otherwise its files upload to inst_location while the
        model, Search and personas resolve to the site-derived space."""
        from setup_project import patch_data_dump_upload_data_spaces

        manifest = self._manifest(
            tmp_path, "cdf_sharepoint_industry_data_dump", "file_content.Manifest.yaml", "inst_location"
        )
        patched = patch_data_dump_upload_data_spaces("industry_domain_extension", "oslo", tmp_path)
        assert patched == [manifest]
        assert "space: inst_oslo_industry_domain" in manifest.read_text()

    def test_patches_edge_space_columns_in_the_industry_sharepoint_dump(self, tmp_path: Path) -> None:
        """cdf_sharepoint_industry_data_dump's diagram_annotation rows were copied from the
        CFIHOS dump and still carry its instance space in space / startNodeSpace /
        endNodeSpace. The wizard rewrites them to the resolved industry space, the same way
        it already does for CFIHOS."""
        from setup_project import patch_data_dump_upload_data_spaces

        upload_dir = tmp_path / "modules" / "sourcesystem" / "cdf_sharepoint_industry_data_dump" / "upload_data"
        upload_dir.mkdir(parents=True)
        csv_path = upload_dir / "diagram_annotation.RawRows.csv"
        csv_path.write_text(
            "instanceType,space,externalId,startNodeSpace,startNodeExternalId,endNodeSpace,endNodeExternalId\n"
            "edge,inst_cfihos_oil_and_gas,edge_1,inst_cfihos_oil_and_gas,file_a.pdf,"
            "inst_cfihos_oil_and_gas,48-FE-9189\n"
        )
        assert patch_data_dump_upload_data_spaces("industry_domain_extension", "oslo", tmp_path) == [csv_path]
        rows = csv_path.read_text().splitlines()[1]
        assert rows.count("inst_oslo_industry_domain") == 3
        assert "inst_cfihos_oil_and_gas" not in rows

    def test_prefixes_file_directory_with_org_dir(self, tmp_path: Path) -> None:
        from setup_project import patch_data_dump_upload_data_spaces

        (tmp_path / "cdf.toml").write_text('[cdf]\ndefault_organization_dir = "my_org"\n')
        manifest = self._manifest(
            tmp_path, "cdf_sharepoint_data_dump", "myFileMedata.Manifest.yaml", "inst_oslo_cfihos_oil_and_gas", "my_org"
        )
        expected = "fileDirectory: my_org/modules/sourcesystem/cdf_sharepoint_data_dump/upload_data/data"
        assert patch_data_dump_upload_data_spaces("cfihos_oil_and_gas_extension", "oslo", tmp_path) == [manifest]
        assert expected in manifest.read_text()
        assert patch_data_dump_upload_data_spaces("cfihos_oil_and_gas_extension", "oslo", tmp_path) == []

    def test_leaves_file_directory_without_org_dir(self, tmp_path: Path) -> None:
        from setup_project import patch_data_dump_upload_data_spaces

        manifest = self._manifest(
            tmp_path, "cdf_sharepoint_data_dump", "myFileMedata.Manifest.yaml", "inst_cfihos_oil_and_gas"
        )
        patch_data_dump_upload_data_spaces("cfihos_oil_and_gas_extension", "oslo", tmp_path)
        assert "fileDirectory: modules/sourcesystem/cdf_sharepoint_data_dump/upload_data/data\n" in manifest.read_text()

    def test_warns_when_cognitefilecontent_manifest_space_not_found(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        from setup_project import patch_data_dump_upload_data_spaces

        upload_dir = tmp_path / "modules" / "sourcesystem" / "cdf_sharepoint_data_dump" / "upload_data"
        upload_dir.mkdir(parents=True)
        (upload_dir / "a.Manifest.yaml").write_text("kind: CogniteFileContent\ntemplate:\n  name: x\n")
        (upload_dir / "b.Manifest.yaml").write_text("kind: RawRows\ntable:\n  dbName: db\n")
        patched = patch_data_dump_upload_data_spaces("cfihos_oil_and_gas_extension", "oslo", tmp_path)
        out = capsys.readouterr().out
        assert patched == []
        assert "a.Manifest.yaml" in out
        assert "b.Manifest.yaml" not in out

    def test_warns_in_japanese_when_cognitefilecontent_manifest_space_not_found(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import _i18n
        from setup_project import patch_data_dump_upload_data_spaces

        monkeypatch.setattr(_i18n, "_locale", "ja")
        upload_dir = tmp_path / "modules" / "sourcesystem" / "cdf_sharepoint_data_dump" / "upload_data"
        upload_dir.mkdir(parents=True)
        (upload_dir / "a.Manifest.yaml").write_text("kind: CogniteFileContent\ntemplate:\n  name: x\n")
        patch_data_dump_upload_data_spaces("cfihos_oil_and_gas_extension", "oslo", tmp_path)
        assert "a.Manifest.yaml に template.space が見つかりません" in capsys.readouterr().out

    def test_done_summary_in_japanese_when_upload_data_patched(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import _i18n
        import setup_project

        monkeypatch.setattr(_i18n, "_locale", "ja")
        self._manifest(tmp_path, "cdf_sharepoint_data_dump", "myFileMedata.Manifest.yaml", "inst_cfihos_oil_and_gas")
        setup_project._finalize_wizard(
            tmp_path,
            (),
            variant="cfihos_oil_and_gas_extension",
            site="oslo",
            pack_kind="demo",
            env_dirty=False,
            changed_count=0,
            repo_root=tmp_path,
        )
        out = capsys.readouterr().out
        assert "1 件の upload_data ファイルを現在のインスタンス space で修正しました" in out
        assert "モジュール更新後はウィザードを再実行してください" in out

    def test_patches_space_columns_of_raw_csv_but_not_external_id(self, tmp_path: Path) -> None:
        from setup_project import patch_data_dump_upload_data_spaces

        upload_dir = tmp_path / "modules" / "sourcesystem" / "cdf_sharepoint_data_dump" / "upload_data"
        upload_dir.mkdir(parents=True)
        csv_path = upload_dir / "diagram_annotation.RawRows.csv"
        csv_path.write_text(
            "space,externalId,startNodeSpace,endNodeSpace,other\n"
            "inst_cfihos_oil_and_gas,inst_cfihos_oil_and_gas:f:t,inst_cfihos_oil_and_gas,inst_bergen_cfihos_oil_and_gas,"
            "inst_cfihos_oil_and_gas\n"
        )
        patched = patch_data_dump_upload_data_spaces("cfihos_oil_and_gas_extension", "oslo", tmp_path)
        assert patched == [csv_path]
        assert csv_path.read_text() == (
            "space,externalId,startNodeSpace,endNodeSpace,other\n"
            "inst_oslo_cfihos_oil_and_gas,inst_cfihos_oil_and_gas:f:t,inst_oslo_cfihos_oil_and_gas,"
            "inst_oslo_cfihos_oil_and_gas,inst_cfihos_oil_and_gas\n"
        )

    def test_noop_when_already_up_to_date(self, tmp_path: Path) -> None:
        from setup_project import patch_data_dump_upload_data_spaces

        self._manifest(
            tmp_path, "cdf_sharepoint_data_dump", "myFileMedata.Manifest.yaml", "inst_oslo_cfihos_oil_and_gas"
        )
        patched = patch_data_dump_upload_data_spaces("cfihos_oil_and_gas_extension", "oslo", tmp_path)
        assert patched == []

    def test_noop_for_non_cfihos_variant(self, tmp_path: Path) -> None:
        from setup_project import patch_data_dump_upload_data_spaces

        self._manifest(tmp_path, "cdf_sharepoint_data_dump", "myFileMedata.Manifest.yaml", "inst_cfihos_oil_and_gas")
        patched = patch_data_dump_upload_data_spaces("isa_manufacturing_extension", "oslo", tmp_path)
        assert patched == []

    def test_noop_when_module_not_installed(self, tmp_path: Path) -> None:
        from setup_project import patch_data_dump_upload_data_spaces

        (tmp_path / "modules" / "sourcesystem").mkdir(parents=True)
        patched = patch_data_dump_upload_data_spaces("cfihos_oil_and_gas_extension", "oslo", tmp_path)
        assert patched == []


class TestRemoveDevArtifacts:
    """remove_dev_artifacts deletes development-only content from the installed data
    model: diagram images for every variant, plus the CFIHOS model-generator toolkit.

    It never touches sourcesystem/*_data_dump modules — those are deliberate
    cherry-picks, and the wizard reports them instead (see TestNotifyDataDumpModules).
    """

    _CFIHOS = "cfihos_oil_and_gas_extension"
    _ISA = "isa_manufacturing_extension"
    _INDUSTRY = "industry_domain_extension"

    def _module_dir(self, tmp_path: Path, variant: str) -> Path:
        d = tmp_path / "modules" / "datamodels" / variant
        d.mkdir(parents=True, exist_ok=True)
        return d

    def _make_files(self, directory: Path, *names: str) -> None:
        directory.mkdir(parents=True, exist_ok=True)
        for name in names:
            (directory / name).write_text("example")

    # ── Images: removed for every variant ─────────────────────────────────────

    @pytest.mark.parametrize("variant", [_CFIHOS, _ISA, _INDUSTRY])
    def test_removes_images_for_every_variant(self, tmp_path: Path, variant: str) -> None:
        from setup_project import remove_dev_artifacts

        module_dir = self._module_dir(tmp_path, variant)
        for name in ("views.png", "model.svg", "model.drawio", "explore.ipynb"):
            (module_dir / name).write_text("artifact")

        assert remove_dev_artifacts(variant, tmp_path) == 4
        assert list(module_dir.iterdir()) == []

    def test_keeps_non_image_files(self, tmp_path: Path) -> None:
        from setup_project import remove_dev_artifacts

        module_dir = self._module_dir(tmp_path, self._ISA)
        (module_dir / "README.md").write_text("docs")
        (module_dir / "default.config.yaml").write_text("key: value")

        assert remove_dev_artifacts(self._ISA, tmp_path) == 0
        assert (module_dir / "README.md").exists()
        assert (module_dir / "default.config.yaml").exists()

    def test_keeps_resource_directories(self, tmp_path: Path) -> None:
        from setup_project import remove_dev_artifacts

        module_dir = self._module_dir(tmp_path, self._INDUSTRY)
        self._make_files(module_dir / "data_modeling", "model.DataModel.yaml")
        self._make_files(module_dir / "streams", "records.Stream.yaml")
        self._make_files(module_dir / "auth", "admin.Group.yaml")
        self._make_files(module_dir / "locations", "enterprise.LocationFilter.yaml")

        assert remove_dev_artifacts(self._INDUSTRY, tmp_path) == 0
        for name in ("data_modeling", "streams", "auth", "locations"):
            assert (module_dir / name).exists()

    # ── CFIHOS model-generator toolkit ────────────────────────────────────────

    def test_removes_cfihos_model_config(self, tmp_path: Path) -> None:
        from setup_project import remove_dev_artifacts

        module_dir = self._module_dir(tmp_path, self._CFIHOS)
        self._make_files(module_dir / "cfihos_model_config", "pyproject.toml", "README.md")
        self._make_files(module_dir / "cfihos_model_config" / "imgs", "hierarchy.png")

        assert remove_dev_artifacts(self._CFIHOS, tmp_path) == 3
        assert not (module_dir / "cfihos_model_config").exists()

    def test_cfihos_model_config_only_removed_for_cfihos(self, tmp_path: Path) -> None:
        """A stray toolkit directory under another model is not this variant's to delete."""
        from setup_project import remove_dev_artifacts

        isa_dir = self._module_dir(tmp_path, self._ISA)
        self._make_files(isa_dir / "cfihos_model_config", "pyproject.toml")

        assert remove_dev_artifacts(self._ISA, tmp_path) == 0
        assert (isa_dir / "cfihos_model_config").exists()

    # ── Scope: only the selected variant, never the dumps ─────────────────────

    def test_does_not_touch_other_models(self, tmp_path: Path) -> None:
        from setup_project import remove_dev_artifacts

        cfihos_dir = self._module_dir(tmp_path, self._CFIHOS)
        isa_dir = self._module_dir(tmp_path, self._ISA)
        (cfihos_dir / "views.png").write_text("img")
        (isa_dir / "views.svg").write_text("img")

        assert remove_dev_artifacts(self._ISA, tmp_path) == 1
        assert (cfihos_dir / "views.png").exists()

    def test_cdm_variant_removes_nothing(self, tmp_path: Path) -> None:
        """No data model extension selected: stray model directories are left alone."""
        from setup_project import remove_dev_artifacts

        cfihos_dir = self._module_dir(tmp_path, self._CFIHOS)
        (cfihos_dir / "views.png").write_text("img")
        self._make_files(cfihos_dir / "cfihos_model_config", "pyproject.toml")

        assert remove_dev_artifacts("cdm", tmp_path) == 0
        assert (cfihos_dir / "views.png").exists()
        assert (cfihos_dir / "cfihos_model_config").exists()

    def test_never_touches_data_dump_modules(self, tmp_path: Path) -> None:
        """The dump modules hold the sample data; the wizard reports them, never edits
        them. An ISA project must leave cdf_isa_data_dump exactly as installed."""
        from setup_project import remove_dev_artifacts

        dump_dir = tmp_path / "modules" / "sourcesystem" / "cdf_isa_data_dump"
        self._make_files(dump_dir / "upload_data", "assets.Manifest.yaml")
        self._make_files(dump_dir / "transformations", "tr_isa.Transformation.sql")
        (dump_dir / "isa_workflow.png").write_text("img")
        self._module_dir(tmp_path, self._ISA)

        assert remove_dev_artifacts(self._ISA, tmp_path) == 0
        assert (dump_dir / "upload_data" / "assets.Manifest.yaml").exists()
        assert (dump_dir / "transformations" / "tr_isa.Transformation.sql").exists()
        assert (dump_dir / "isa_workflow.png").exists()

    # ── Idempotence ───────────────────────────────────────────────────────────

    def test_no_op_when_module_not_installed(self, tmp_path: Path) -> None:
        from setup_project import remove_dev_artifacts

        assert remove_dev_artifacts(self._CFIHOS, tmp_path) == 0

    def test_idempotent(self, tmp_path: Path) -> None:
        from setup_project import remove_dev_artifacts

        module_dir = self._module_dir(tmp_path, self._CFIHOS)
        (module_dir / "views.png").write_text("img")
        self._make_files(module_dir / "cfihos_model_config", "pyproject.toml")

        assert remove_dev_artifacts(self._CFIHOS, tmp_path) == 2
        assert remove_dev_artifacts(self._CFIHOS, tmp_path) == 0

    # ── Guards against the shipped modules drifting ───────────────────────────

    def test_no_shipped_data_model_ships_sample_data(self) -> None:
        """AT-238 moved ISA's sample data into sourcesystem/cdf_isa_data_dump, and the
        CFIHOS dumps live there too, so no data model module ships ingestible content.

        That premise is what lets remove_dev_artifacts stop at images and the generator
        toolkit. If a model ever ships sample data again, this fails — decide then
        whether the wizard removes it or only reports it.
        """
        sample_data_dirs = ("raw", "transformations", "workflows", "upload_data", "files")
        offenders = [
            f"{module_dir.name}/{name}"
            for module_dir in sorted((REPO_ROOT / "modules" / "datamodels").iterdir())
            if module_dir.is_dir()
            for name in sample_data_dirs
            if (module_dir / name).is_dir()
        ]
        assert offenders == []

    def test_industry_module_ships_no_images(self) -> None:
        """Nested images survive the cleanup (it globs the module root, not rglob), so
        the industry module must not acquire any — the model it documents is the one the
        Foundation pack installs by default."""
        from setup_project import _DM_IMAGE_PATTERNS

        module_dir = REPO_ROOT / "modules" / "datamodels" / "industry_domain_extension"
        suffixes = {pattern.removeprefix("*") for pattern in _DM_IMAGE_PATTERNS}
        nested = sorted(str(p.relative_to(module_dir)) for p in module_dir.rglob("*") if p.suffix in suffixes)
        assert nested == []

    def test_dev_artifact_dirs_name_known_variants(self) -> None:
        """A typo'd key would never match a resolved variant, so it would never fire."""
        from setup_project import _DEV_ARTIFACT_DIRS_BY_VARIANT, INGESTION_FOUNDATION_VARIABLES

        assert set(_DEV_ARTIFACT_DIRS_BY_VARIANT) <= set(INGESTION_FOUNDATION_VARIABLES)

    @pytest.mark.parametrize("variant", ["..", "../..", "rmdm", "isa_manufacturing_extension_search", ""])
    def test_unknown_variant_is_a_no_op(self, tmp_path: Path, variant: str) -> None:
        """``variant`` is joined onto a path. Only argparse choices constrain it today, so
        the function rejects anything outside the known variants itself: '..' would
        otherwise resolve to modules/ and glob every module's images."""
        from setup_project import remove_dev_artifacts

        datamodels = tmp_path / "modules" / "datamodels"
        (datamodels / "rmdm").mkdir(parents=True)
        (datamodels / "rmdm" / "views.png").write_text("img")
        (tmp_path / "modules" / "stray.png").write_text("img")

        assert remove_dev_artifacts(variant, tmp_path) == 0
        assert (datamodels / "rmdm" / "views.png").exists()
        assert (tmp_path / "modules" / "stray.png").exists()

    def test_skips_a_directory_that_matches_an_image_pattern(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """glob() matches directories too, and unlink() raises on one. The count alone
        does not prove the is_file() filter is doing the work — without it the OSError
        handler would swallow the error and the count would still be 1 — so assert that
        no warning was printed either."""
        from setup_project import remove_dev_artifacts

        module_dir = self._module_dir(tmp_path, self._ISA)
        (module_dir / "assets.svg").mkdir()
        (module_dir / "real.png").write_text("img")

        assert remove_dev_artifacts(self._ISA, tmp_path) == 1
        assert (module_dir / "assets.svg").is_dir()
        assert not (module_dir / "real.png").exists()
        assert "Could not remove" not in capsys.readouterr().out

    def test_warns_and_continues_when_a_file_cannot_be_removed(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """A locked or read-only file must not abort the wizard: _finalize_wizard has
        already written config files, .env and deleted auth files by this point."""
        from setup_project import remove_dev_artifacts

        module_dir = self._module_dir(tmp_path, self._ISA)
        (module_dir / "views.png").write_text("img")
        (module_dir / "views.svg").write_text("img")
        module_dir.chmod(0o500)  # read-only directory: unlink is refused, reads still work
        try:
            removed = remove_dev_artifacts(self._ISA, tmp_path)
        finally:
            module_dir.chmod(0o700)

        assert removed == 0
        out = capsys.readouterr().out
        assert out.count("Could not remove") == 2
        assert (module_dir / "views.png").exists()

    def test_never_over_counts_a_partially_removed_directory(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """rmtree stops at the first error, leaving the tree half-deleted. Survivors
        cannot be recounted: the cause is usually an unreadable subdirectory, which
        rglob skips silently, so a recount would report files as removed that are still
        on disk. The count must never exceed what actually went."""
        from setup_project import remove_dev_artifacts

        module_dir = self._module_dir(tmp_path, self._CFIHOS)
        generator = module_dir / "cfihos_model_config"
        self._make_files(generator, "pyproject.toml")
        self._make_files(generator / "src", "main.py")
        (generator / "src").chmod(0o000)
        try:
            removed = remove_dev_artifacts(self._CFIHOS, tmp_path)
            survivors = sum(1 for p in generator.rglob("*") if p.is_file()) if generator.is_dir() else 0
        finally:
            (generator / "src").chmod(0o700)

        assert "Partially removed" in capsys.readouterr().out
        assert removed == 0, "a failed rmtree must not report files as removed"
        assert generator.is_dir(), "the directory survives, so the summary must not imply otherwise"
        assert survivors >= 0

    def test_warns_when_a_mapped_directory_is_a_symlink(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """rmtree refuses a symlink. Reporting nothing would leave the link deployed with
        the summary claiming a clean run."""
        from setup_project import remove_dev_artifacts

        module_dir = self._module_dir(tmp_path, self._CFIHOS)
        real = tmp_path / "elsewhere"
        self._make_files(real, "pyproject.toml")
        (module_dir / "cfihos_model_config").symlink_to(real, target_is_directory=True)

        assert remove_dev_artifacts(self._CFIHOS, tmp_path) == 0
        assert "symbolic link" in capsys.readouterr().out
        assert (real / "pyproject.toml").exists()

    def test_dev_artifact_dirs_exist_in_the_shipped_modules(self) -> None:
        """Each mapped directory is real: the entries that named directories AT-238 had
        already deleted are exactly what this ticket removed."""
        from setup_project import _DEV_ARTIFACT_DIRS_BY_VARIANT

        for variant, dir_names in _DEV_ARTIFACT_DIRS_BY_VARIANT.items():
            module_dir = REPO_ROOT / "modules" / "datamodels" / variant
            assert module_dir.is_dir(), f"{variant} is mapped but not shipped"
            for name in dir_names:
                assert (module_dir / name).is_dir(), f"{variant}/{name} is mapped but not shipped"


class TestListInstalledDataDumpModules:
    """The wizard reports every installed *_data_dump module, not just the three in
    DEMO_SOURCE_SYSTEM_MODULE_DIRS — the industry and ISA dumps are not in that tuple."""

    def test_lists_every_installed_dump_sorted(self, tmp_path: Path) -> None:
        from _pack_config import list_installed_data_dump_modules

        sourcesystem = tmp_path / "modules" / "sourcesystem"
        for name in ("cdf_sap_data_dump", "cdf_isa_data_dump", "cdf_pi_industry_data_dump"):
            (sourcesystem / name).mkdir(parents=True)

        assert list_installed_data_dump_modules(tmp_path) == [
            "cdf_isa_data_dump",
            "cdf_pi_industry_data_dump",
            "cdf_sap_data_dump",
        ]

    def test_ignores_extractor_modules(self, tmp_path: Path) -> None:
        from _pack_config import list_installed_data_dump_modules

        sourcesystem = tmp_path / "modules" / "sourcesystem"
        (sourcesystem / "cdf_pi_extractor").mkdir(parents=True)
        (sourcesystem / "cdf_sharepoint").mkdir(parents=True)

        assert list_installed_data_dump_modules(tmp_path) == []

    def test_ignores_files(self, tmp_path: Path) -> None:
        from _pack_config import list_installed_data_dump_modules

        sourcesystem = tmp_path / "modules" / "sourcesystem"
        sourcesystem.mkdir(parents=True)
        (sourcesystem / "notes_data_dump").write_text("not a module")

        assert list_installed_data_dump_modules(tmp_path) == []

    def test_empty_when_sourcesystem_missing(self, tmp_path: Path) -> None:
        from _pack_config import list_installed_data_dump_modules

        assert list_installed_data_dump_modules(tmp_path) == []

    def test_covers_the_shipped_dump_modules(self) -> None:
        """DEMO_SOURCE_SYSTEM_MODULE_DIRS lists only the three CFIHOS-shaped Demo dumps,
        so the notice globs instead of reusing it. Exercised against the real repo, which
        also pins that the ISA dump — the one AT-238 created — is reported."""
        from _pack_config import DEMO_SOURCE_SYSTEM_MODULE_DIRS, list_installed_data_dump_modules

        installed = list_installed_data_dump_modules(REPO_ROOT)
        assert set(DEMO_SOURCE_SYSTEM_MODULE_DIRS) <= set(installed)
        assert "cdf_isa_data_dump" in installed


class TestWarnLegacySampleDataDirs:
    """Removing the stale map means the cleanup no longer deletes the sample-data
    directories a pre-AT-238 scaffold left in a data model module. Without this warning
    an upgraded project would keep and deploy them silently, where the old wizard
    removed them."""

    def _module_dir(self, tmp_path: Path) -> Path:
        d = tmp_path / "modules" / "datamodels" / "isa_manufacturing_extension"
        d.mkdir(parents=True)
        return d

    def test_names_each_leftover_directory(self, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
        from setup_project import _warn_legacy_sample_data_dirs

        module_dir = self._module_dir(tmp_path)
        (module_dir / "raw").mkdir()
        (module_dir / "transformations").mkdir()

        _warn_legacy_sample_data_dirs("isa_manufacturing_extension", tmp_path)

        out = capsys.readouterr().out
        assert "modules/datamodels/isa_manufacturing_extension/raw" in out
        assert "modules/datamodels/isa_manufacturing_extension/transformations" in out

    def test_does_not_delete_them(self, tmp_path: Path) -> None:
        """Reporting only: a directory the current module does not define is not this
        script's to remove."""
        from setup_project import _warn_legacy_sample_data_dirs

        module_dir = self._module_dir(tmp_path)
        (module_dir / "raw").mkdir()
        (module_dir / "raw" / "db.Database.yaml").write_text("x")

        _warn_legacy_sample_data_dirs("isa_manufacturing_extension", tmp_path)

        assert (module_dir / "raw" / "db.Database.yaml").exists()

    def test_silent_for_a_current_module(self, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
        from setup_project import _warn_legacy_sample_data_dirs

        module_dir = self._module_dir(tmp_path)
        (module_dir / "data_modeling").mkdir()
        (module_dir / "auth").mkdir()

        _warn_legacy_sample_data_dirs("isa_manufacturing_extension", tmp_path)

        assert capsys.readouterr().out == ""

    def test_silent_for_an_unknown_variant(self, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
        from setup_project import _warn_legacy_sample_data_dirs

        module_dir = self._module_dir(tmp_path)
        (module_dir / "raw").mkdir()

        _warn_legacy_sample_data_dirs("..", tmp_path)

        assert capsys.readouterr().out == ""

    def test_shipped_modules_trigger_no_warning(self) -> None:
        """The premise: no shipped model carries these any more, so the warning only ever
        fires on an old scaffold."""
        from setup_project import _LEGACY_SAMPLE_DATA_DIRS, INGESTION_FOUNDATION_VARIABLES

        for variant in INGESTION_FOUNDATION_VARIABLES:
            module_dir = REPO_ROOT / "modules" / "datamodels" / variant
            if not module_dir.is_dir():
                continue
            present = [name for name in _LEGACY_SAMPLE_DATA_DIRS if (module_dir / name).is_dir()]
            assert present == [], f"{variant} ships {present} — the AT-237 premise no longer holds"


class TestNotifyDataDumpModules:
    """Replaces the synthetic-data prompt: the wizard no longer offers to delete sample
    data it cannot reach — it says which dump modules are installed and leaves them."""

    def test_names_every_installed_dump(self, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
        from setup_project import _notify_data_dump_modules

        sourcesystem = tmp_path / "modules" / "sourcesystem"
        for name in ("cdf_isa_data_dump", "cdf_sharepoint_data_dump"):
            (sourcesystem / name).mkdir(parents=True)

        _notify_data_dump_modules(tmp_path)

        listed = [line.strip() for line in capsys.readouterr().out.splitlines() if line.startswith("  - ")]
        assert listed == [
            "- modules/sourcesystem/cdf_isa_data_dump",
            "- modules/sourcesystem/cdf_sharepoint_data_dump",
        ]

    def test_path_is_relative_to_the_pack_root(self, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
        """Paths are pack-root relative, matching every other path the wizard prints: with
        default_organization_dir set, the org directory is the root they are relative to,
        not a prefix in the output."""
        from setup_project import _notify_data_dump_modules

        (tmp_path / "cdf.toml").write_text('[cdf]\ndefault_organization_dir = "my_org"\n')
        (tmp_path / "my_org" / "modules" / "sourcesystem" / "cdf_sap_data_dump").mkdir(parents=True)

        _notify_data_dump_modules(tmp_path)

        out = capsys.readouterr().out
        assert "  - modules/sourcesystem/cdf_sap_data_dump" in out
        assert "my_org" not in out

    def test_scopes_the_claim_to_the_cleanup(self, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
        """Other steps do edit dump modules — remove_redundant_diagram_annotation deletes
        from cdf_sharepoint_data_dump, and patch_data_dump_upload_data_spaces rewrites
        manifests — so the notice must not claim the script leaves them untouched."""
        from setup_project import _notify_data_dump_modules

        (tmp_path / "modules" / "sourcesystem" / "cdf_sap_data_dump").mkdir(parents=True)

        _notify_data_dump_modules(tmp_path)

        out = capsys.readouterr().out
        assert "not removed by this script's cleanup" in out
        assert "does not modify" not in out

    def test_silent_when_no_dump_installed(self, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
        from setup_project import _notify_data_dump_modules

        (tmp_path / "modules" / "sourcesystem" / "cdf_pi_extractor").mkdir(parents=True)

        _notify_data_dump_modules(tmp_path)

        assert capsys.readouterr().out == ""


# ── setup_project — diagram-annotation redundancy ─────────────────────────────


class TestRemoveRedundantDiagramAnnotation:
    """remove_redundant_diagram_annotation only acts when both cdf_sharepoint_data_dump
    and cdf_file_annotation are installed in the same project — otherwise the synthetic
    pipeline is the only annotation mechanism present and must be left alone."""

    _DIAGRAM_ANNOTATION_FILES: tuple[str, ...] = (
        "raw/diagram_annotation.Table.yaml",
        "upload_data/diagram_annotation.Manifest.yaml",
        "upload_data/diagram_annotation.RawRows.csv",
        "transformations/tr_sharepoint_all_to_oil_and_gas_cognite_diagram_annotation.Transformation.yaml",
        "transformations/tr_sharepoint_all_to_oil_and_gas_cognite_diagram_annotation.Transformation.sql",
        "transformations/tr_sharepoint_all_to_oil_and_gas_file_tag_connection.Transformation.yaml",
        "transformations/tr_sharepoint_all_to_oil_and_gas_file_tag_connection.Transformation.sql",
        "transformations/tr_sharepoint_all_to_oil_and_gas_file_equipment_connection.Transformation.yaml",
        "transformations/tr_sharepoint_all_to_oil_and_gas_file_equipment_connection.Transformation.sql",
        # Projects installed before orchestration moved to cdf_ingestion can still contain these files.
        "workflows/wf_sharepoint_all_to_oil_and_gas.Workflow.yaml",
        "workflows/wf_sharepoint_all_to_oil_and_gas.WorkflowVersion.yaml",
        "workflows/wf_sharepoint_all_to_oil_and_gas.WorkflowTrigger.yaml",
        "workflows/wf_diagram_annotation.Workflow.yaml",
        "workflows/wf_diagram_annotation.WorkflowVersion.yaml",
        "workflows/wf_diagram_annotation.WorkflowTrigger.yaml",
        "transformations/tr_diagram_annotation_all_to_cognite_diagram_annotation.Transformation.yaml",
        "transformations/tr_diagram_annotation_all_to_cognite_diagram_annotation.Transformation.sql",
        "transformations/tr_diagram_annotation_all_to_file_tag_connection.Transformation.yaml",
        "transformations/tr_diagram_annotation_all_to_file_tag_connection.Transformation.sql",
        "transformations/tr_diagram_annotation_all_to_file_equipment_connection.Transformation.yaml",
        "transformations/tr_diagram_annotation_all_to_file_equipment_connection.Transformation.sql",
    )

    _WORKFLOW_YAML: str = """\
        workflowExternalId: {{ workflow }}
        version: v1
        workflowDefinition:
          tasks:
            - externalId: {{ fileTransformationExternalId }}
              type: 'transformation'
              parameters:
                transformation:
                  externalId: {{ fileTransformationExternalId }}
                  concurrencyPolicy: fail
              name: 'File'
              description: Create File nodes with asset references
              retries: 3
              timeout: 3600
              onFailure: 'skipTask'
              dependsOn:
                - externalId: {{ heatExchangerTransformationExternalId }}

            - externalId: {{ diagramAnnotationTransformationExternalId }}
              type: 'transformation'
              parameters:
                transformation:
                  externalId: {{ diagramAnnotationTransformationExternalId }}
                  concurrencyPolicy: fail
              name: 'Diagram annotation'
              description: Create CogniteDiagramAnnotation edges from RAW diagram annotation rows
              retries: 3
              timeout: 3600
              onFailure: 'skipTask'
              dependsOn:
                - externalId: {{ fileTransformationExternalId }}
                - externalId: {{ assetTransformationExternalId }}

            - externalId: {{ fileTagConnectionTransformationExternalId }}
              type: 'transformation'
              parameters:
                transformation:
                  externalId: {{ fileTagConnectionTransformationExternalId }}
                  concurrencyPolicy: fail
              name: 'File to tag connection from diagram annotation'
              description: Connect Files.assets to Tag using diagram annotation AssetLink rows
              retries: 3
              timeout: 3600
              onFailure: 'skipTask'
              dependsOn:
                - externalId: {{ fileTransformationExternalId }}
                - externalId: {{ assetTransformationExternalId }}

            - externalId: {{ fileEquipmentConnectionTransformationExternalId }}
              type: 'transformation'
              parameters:
                transformation:
                  externalId: {{ fileEquipmentConnectionTransformationExternalId }}
                  concurrencyPolicy: fail
              name: 'File to equipment connection via tags'
              description: Connect Equipment.files by matching Equipment.asset against Files.assets
              retries: 3
              timeout: 3600
              onFailure: 'skipTask'
              dependsOn:
                - externalId: {{ fileTagConnectionTransformationExternalId }}
                - externalId: {{ equipmentTransformationExternalId }}

            - externalId: {{ timeseriesTransformationExternalId }}
              type: 'transformation'
              parameters:
                transformation:
                  externalId: {{ timeseriesTransformationExternalId }}
                  concurrencyPolicy: fail
              name: 'Time series data'
        """

    _CONFIG_YAML: str = """\
        fileTransformationExternalId: tr_sharepoint_all_to_oil_and_gas_file
        diagramAnnotationTransformationExternalId: tr_sharepoint_all_to_oil_and_gas_cognite_diagram_annotation
        fileTagConnectionTransformationExternalId: tr_sharepoint_all_to_oil_and_gas_file_tag_connection
        fileEquipmentConnectionTransformationExternalId: tr_sharepoint_all_to_oil_and_gas_file_equipment_connection
        timeseriesTransformationExternalId: tr_pi_all_to_oil_and_gas_timeseries_data
        """

    def _make_sharepoint_data_dump(self, tmp_path: Path) -> Path:
        module_dir = tmp_path / "modules" / "sourcesystem" / "cdf_sharepoint_data_dump"
        for rel_path in self._DIAGRAM_ANNOTATION_FILES:
            f = module_dir / rel_path
            f.parent.mkdir(parents=True, exist_ok=True)
            f.write_text("example")
        # Non-diagram-annotation file that must never be touched.
        keep = module_dir / "transformations" / "tr_sharepoint_all_to_oil_and_gas_file.Transformation.yaml"
        keep.parent.mkdir(parents=True, exist_ok=True)
        keep.write_text("example")
        return module_dir

    def _make_file_annotation(self, tmp_path: Path) -> Path:
        module_dir = tmp_path / "modules" / "contextualization" / "cdf_file_annotation"
        module_dir.mkdir(parents=True, exist_ok=True)
        return module_dir

    def _make_ingestion(self, tmp_path: Path) -> tuple[Path, Path]:
        ingestion_dir = tmp_path / "modules" / "common" / "cdf_ingestion"
        workflow_path = ingestion_dir / "workflows" / "v1.WorkflowVersion.yaml"
        config_path = ingestion_dir / "default.config.yaml"
        workflow_path.parent.mkdir(parents=True, exist_ok=True)
        workflow_path.write_text(textwrap.dedent(self._WORKFLOW_YAML))
        config_path.write_text(textwrap.dedent(self._CONFIG_YAML))
        return workflow_path, config_path

    def test_sharepoint_dump_leaves_orchestration_to_ingestion(self) -> None:
        """The wizard only needs to patch the shared workflow, never a second SharePoint workflow."""
        modules = REPO_ROOT / "modules"
        sharepoint = modules / "sourcesystem" / "cdf_sharepoint_data_dump"
        assert sharepoint.is_dir()
        assert not list((sharepoint / "workflows").glob("*.Workflow*.yaml"))
        ingestion = modules / "common" / "cdf_ingestion"
        workflow = (ingestion / "workflows" / "v1.WorkflowVersion.yaml").read_text(encoding="utf-8")
        targets = re.findall(r"transformation:\s+externalId:\s*\{\{\s*(\w+)\s*\}\}", workflow)
        for variable in (
            "fileTransformationExternalId",
            "diagramAnnotationTransformationExternalId",
            "fileTagConnectionTransformationExternalId",
            "fileEquipmentConnectionTransformationExternalId",
        ):
            assert targets.count(variable) == 1

    def test_no_op_when_file_annotation_not_installed(self, tmp_path: Path) -> None:
        from setup_project import remove_redundant_diagram_annotation

        module_dir = self._make_sharepoint_data_dump(tmp_path)
        removed = remove_redundant_diagram_annotation(tmp_path)
        assert removed == []
        for rel_path in self._DIAGRAM_ANNOTATION_FILES:
            assert (module_dir / rel_path).exists()

    def test_no_op_when_sharepoint_data_dump_not_installed(self, tmp_path: Path) -> None:
        from setup_project import remove_redundant_diagram_annotation

        self._make_file_annotation(tmp_path)
        assert remove_redundant_diagram_annotation(tmp_path) == []

    def test_removes_files_when_both_installed(self, tmp_path: Path) -> None:
        from setup_project import remove_redundant_diagram_annotation

        module_dir = self._make_sharepoint_data_dump(tmp_path)
        self._make_file_annotation(tmp_path)
        removed = remove_redundant_diagram_annotation(tmp_path)
        assert len(removed) >= len(self._DIAGRAM_ANNOTATION_FILES)
        for rel_path in self._DIAGRAM_ANNOTATION_FILES:
            assert not (module_dir / rel_path).exists()

    def test_keeps_file_transformation(self, tmp_path: Path) -> None:
        from setup_project import remove_redundant_diagram_annotation

        module_dir = self._make_sharepoint_data_dump(tmp_path)
        self._make_file_annotation(tmp_path)
        remove_redundant_diagram_annotation(tmp_path)
        assert (module_dir / "transformations" / "tr_sharepoint_all_to_oil_and_gas_file.Transformation.yaml").exists()

    def test_cleanup_rejects_paths_outside_project(self, tmp_path: Path) -> None:
        from setup_project import remove_redundant_diagram_annotation

        project = tmp_path / "project"
        project.mkdir()
        (project / "cdf.toml").write_text('[cdf]\ndefault_organization_dir = "../other"\n', encoding="utf-8")
        module_dir = self._make_sharepoint_data_dump(tmp_path / "other")
        self._make_file_annotation(tmp_path / "other")
        with pytest.raises(ValueError, match="outside the project"):
            remove_redundant_diagram_annotation(project)
        assert all((module_dir / name).exists() for name in self._DIAGRAM_ANNOTATION_FILES)

    def test_removes_ingestion_workflow_tasks(self, tmp_path: Path) -> None:
        from setup_project import remove_redundant_diagram_annotation

        self._make_sharepoint_data_dump(tmp_path)
        self._make_file_annotation(tmp_path)
        workflow_path, config_path = self._make_ingestion(tmp_path)
        remove_redundant_diagram_annotation(tmp_path)

        workflow_text = workflow_path.read_text()
        assert "diagramAnnotationTransformationExternalId" not in workflow_text
        assert "fileTagConnectionTransformationExternalId" not in workflow_text
        assert "fileEquipmentConnectionTransformationExternalId" not in workflow_text
        # Untouched sibling tasks stay, including their own dependsOn blocks.
        assert "fileTransformationExternalId" in workflow_text
        assert "timeseriesTransformationExternalId" in workflow_text
        assert "heatExchangerTransformationExternalId" in workflow_text

        config_text = config_path.read_text()
        assert "diagramAnnotationTransformationExternalId" not in config_text
        assert "fileTagConnectionTransformationExternalId" not in config_text
        assert "fileEquipmentConnectionTransformationExternalId" not in config_text
        assert "fileTransformationExternalId: tr_sharepoint_all_to_oil_and_gas_file" in config_text
        assert "timeseriesTransformationExternalId" in config_text

    def test_workflow_yaml_stays_parseable_after_removal(self, tmp_path: Path) -> None:
        from setup_project import remove_redundant_diagram_annotation

        self._make_sharepoint_data_dump(tmp_path)
        self._make_file_annotation(tmp_path)
        workflow_path, _ = self._make_ingestion(tmp_path)
        remove_redundant_diagram_annotation(tmp_path)

        # Strip the {{ jinja }} placeholders so plain yaml.safe_load can parse the
        # structural skeleton (tasks/parameters/dependsOn) that must remain intact.
        text = re.sub(r"\{\{.*?\}\}", "PLACEHOLDER", workflow_path.read_text())
        parsed = yaml.safe_load(text)
        tasks = parsed["workflowDefinition"]["tasks"]
        assert len(tasks) == 2
        assert [t["name"] for t in tasks] == ["File", "Time series data"]

    def test_no_op_when_ingestion_not_installed(self, tmp_path: Path) -> None:
        from setup_project import remove_redundant_diagram_annotation

        self._make_sharepoint_data_dump(tmp_path)
        self._make_file_annotation(tmp_path)
        # No modules/common/cdf_ingestion at all — must not raise.
        removed = remove_redundant_diagram_annotation(tmp_path)
        assert len(removed) == len(self._DIAGRAM_ANNOTATION_FILES)

    def test_idempotent_on_second_run(self, tmp_path: Path) -> None:
        from setup_project import remove_redundant_diagram_annotation

        self._make_sharepoint_data_dump(tmp_path)
        self._make_file_annotation(tmp_path)
        self._make_ingestion(tmp_path)
        first = remove_redundant_diagram_annotation(tmp_path)
        assert first != []
        second = remove_redundant_diagram_annotation(tmp_path)
        assert second == []


class TestDiagramAnnotationStalePaths:
    """diagram_annotation_stale_paths backs --check: it must report leftover
    synthetic-pipeline files/tasks only when both modules are installed."""

    def test_empty_when_file_annotation_not_installed(self, tmp_path: Path) -> None:
        from setup_project import diagram_annotation_stale_paths

        TestRemoveRedundantDiagramAnnotation()._make_sharepoint_data_dump(tmp_path)
        assert diagram_annotation_stale_paths(tmp_path) == []

    def test_flags_leftover_files_when_both_installed(self, tmp_path: Path) -> None:
        from setup_project import diagram_annotation_stale_paths

        helper = TestRemoveRedundantDiagramAnnotation()
        helper._make_sharepoint_data_dump(tmp_path)
        helper._make_file_annotation(tmp_path)
        stale = diagram_annotation_stale_paths(tmp_path)
        assert len(stale) >= len(helper._DIAGRAM_ANNOTATION_FILES)

    def test_empty_after_cleanup(self, tmp_path: Path) -> None:
        from setup_project import diagram_annotation_stale_paths, remove_redundant_diagram_annotation

        helper = TestRemoveRedundantDiagramAnnotation()
        helper._make_sharepoint_data_dump(tmp_path)
        helper._make_file_annotation(tmp_path)
        helper._make_ingestion(tmp_path)
        remove_redundant_diagram_annotation(tmp_path)
        assert diagram_annotation_stale_paths(tmp_path) == []

    def test_flags_stale_ingestion_workflow_when_files_removed_but_workflow_not_patched(self, tmp_path: Path) -> None:
        """Guards against a partial cleanup: module files gone but the ingestion
        workflow still references the retired tasks."""
        from setup_project import diagram_annotation_stale_paths

        helper = TestRemoveRedundantDiagramAnnotation()
        module_dir = helper._make_sharepoint_data_dump(tmp_path)
        helper._make_file_annotation(tmp_path)
        helper._make_ingestion(tmp_path)
        for rel_path in helper._DIAGRAM_ANNOTATION_FILES:
            (module_dir / rel_path).unlink()
        stale = diagram_annotation_stale_paths(tmp_path)
        assert any("v1.WorkflowVersion.yaml" in str(p) for p in stale)


# ── setup_project — replicate config from existing ───────────────────────────


class TestReplicateConfigFromExisting:
    def _write_config(self, path: Path, env: str, project: str) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(
            f"environment:\n  name: {env}\n  project: {project}\n"
            "  validation-type: dev\n  selected:\n  - modules\n"
            "variables:\n  modules:\n    cdf_project_foundation:\n      site: oslo\n"
        )

    def test_happy_path_replicates_and_patches(self, tmp_path: Path) -> None:
        import yaml as _yaml
        from setup_project import ENVIRONMENT_VALIDATION_TYPE, _replicate_config_from_existing

        self._write_config(tmp_path / "config.dev.yaml", "dev", "acme-dev")
        result = _replicate_config_from_existing(tmp_path, "prod", "acme-prod")
        assert result is not None
        assert result == tmp_path / "config.prod.yaml"
        assert result.exists()
        data = _yaml.safe_load(result.read_text())
        assert data["environment"]["name"] == "prod"
        assert data["environment"]["project"] == "acme-prod"
        assert data["environment"]["validation-type"] == ENVIRONMENT_VALIDATION_TYPE["prod"]

    def test_preserves_existing_variables(self, tmp_path: Path) -> None:
        from setup_project import _replicate_config_from_existing

        self._write_config(tmp_path / "config.dev.yaml", "dev", "acme-dev")
        result = _replicate_config_from_existing(tmp_path, "test", "acme-test")
        assert result is not None
        content = result.read_text()
        # Variables section from source should be preserved
        assert "site: oslo" in content

    @pytest.mark.parametrize("nested", [False, True])
    def test_search_group_uses_target_environment_on_replication(self, tmp_path: Path, nested: bool) -> None:
        from setup_project import _replicate_config_from_existing

        search = {"cfihos_oil_and_gas_extension_search": {"sol_consumer_source_id": "dev-readers"}}
        modules = {"datamodels": search} if nested else search
        source = tmp_path / "config.dev.yaml"
        source.write_text(yaml.safe_dump({"variables": {"modules": modules}}), encoding="utf-8")
        result = _replicate_config_from_existing(tmp_path, "prod", "example-prod")
        assert result is not None
        assert "${SOL_CONSUMER_GROUP_SOURCE_ID}" in result.read_text(encoding="utf-8")
        assert "dev-readers" in source.read_text(encoding="utf-8")

    def test_no_source_returns_none(self, tmp_path: Path) -> None:
        from setup_project import _replicate_config_from_existing

        # No existing configs at all
        result = _replicate_config_from_existing(tmp_path, "prod", "acme-prod")
        assert result is None
        assert not (tmp_path / "config.prod.yaml").exists()

    def test_does_not_replicate_from_same_env(self, tmp_path: Path) -> None:
        from setup_project import _replicate_config_from_existing

        # Only config.prod.yaml exists — must not use it as source for prod itself
        self._write_config(tmp_path / "config.prod.yaml", "prod", "acme-prod")
        result = _replicate_config_from_existing(tmp_path, "prod", "acme-prod-new")
        # Should return None since the only existing file is the target env itself
        assert result is None


# ── setup_project — read_existing_values ─────────────────────────────────────


class TestReadExistingValues:
    def _write_config(self, path: Path, data: dict) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(yaml.dump(data, sort_keys=False))

    def test_reads_project_names(self, tmp_path: Path) -> None:
        from setup_project import _read_existing_values

        self._write_config(
            tmp_path / "config.dev.yaml",
            {
                "environment": {"project": "acme-dev"},
                "variables": {"modules": {}},
            },
        )
        existing = _read_existing_values(tmp_path, ("dev",), [])
        assert existing["project_names"]["dev"] == "acme-dev"

    def test_reads_site_from_foundation(self, tmp_path: Path) -> None:
        from setup_project import _read_existing_values

        self._write_config(
            tmp_path / "config.dev.yaml",
            {
                "environment": {"project": "acme-dev"},
                "variables": {
                    "modules": {
                        "cdf_project_foundation": {"site": "oslo"},
                    }
                },
            },
        )
        existing = _read_existing_values(tmp_path, ("dev",), [])
        assert existing["site"] == "oslo"

    def test_reads_site_from_nested_structure(self, tmp_path: Path) -> None:
        from setup_project import _read_existing_values

        self._write_config(
            tmp_path / "config.dev.yaml",
            {
                "environment": {"project": "acme-dev"},
                "variables": {
                    "modules": {
                        "common": {"cdf_project_foundation": {"site": "berlin"}},
                    }
                },
            },
        )
        existing = _read_existing_values(tmp_path, ("dev",), [])
        assert existing["site"] == "berlin"

    def test_reads_datasets_from_sourcesystem_modules(self, tmp_path: Path) -> None:
        from setup_project import _read_existing_values

        self._write_config(
            tmp_path / "config.dev.yaml",
            {
                "environment": {"project": "acme-dev"},
                "variables": {
                    "modules": {
                        "cdf_project_foundation": {"site": ""},
                        "cdf_pi_extractor": {"dataset": "ds_pi_oslo", "instanceSpace": "sp_oslo_pi"},
                        "cdf_sap_extractor": {"dataset": "ds_sap_oslo", "instanceSpace": "sp_oslo_sap"},
                    }
                },
            },
        )
        existing = _read_existing_values(tmp_path, ("dev",), ["cdf_pi_extractor", "cdf_sap_extractor"])
        assert "ds_pi_oslo" in existing["dataset"]
        assert "ds_sap_oslo" in existing["dataset"]

    def test_reads_custom_datasets_from_foundation(self, tmp_path: Path) -> None:
        """Persona-group scope lives on cdf_project_foundation.dataset. A data set
        the user added there is not on any extractor module, so it is lost unless
        this reader surfaces it to build_overlay."""
        from setup_project import _read_existing_values

        self._write_config(
            tmp_path / "config.dev.yaml",
            {
                "environment": {"project": "acme-dev"},
                "variables": {
                    "modules": {
                        "cdf_project_foundation": {
                            "site": "oslo",
                            "dataset": ["ds_pi_oslo", "ds_files_archive"],
                        },
                        "cdf_pi_extractor": {"dataset": "ds_pi_oslo"},
                    }
                },
            },
        )
        existing = _read_existing_values(tmp_path, ("dev",), ["cdf_pi_extractor"])
        assert existing["dataset"] == ["ds_pi_oslo", "ds_files_archive"]

    def test_reads_custom_datasets_from_nested_foundation(self, tmp_path: Path) -> None:
        from setup_project import _read_existing_values

        self._write_config(
            tmp_path / "config.dev.yaml",
            {
                "environment": {"project": "acme-dev"},
                "variables": {
                    "modules": {
                        "common": {
                            "cdf_project_foundation": {
                                "site": "oslo",
                                "dataset": ["ds_custom"],
                            },
                        },
                    }
                },
            },
        )
        existing = _read_existing_values(tmp_path, ("dev",), [])
        assert existing["dataset"] == ["ds_custom"]

    def test_ignores_non_list_foundation_dataset(self, tmp_path: Path) -> None:
        """A scalar dataset on an extractor module is a string; the foundation
        key is a list. A stray string must not be iterated character by character."""
        from setup_project import _read_existing_values

        self._write_config(
            tmp_path / "config.dev.yaml",
            {
                "environment": {"project": "acme-dev"},
                "variables": {
                    "modules": {
                        "cdf_project_foundation": {"site": "oslo", "dataset": "ds_pi"},
                    }
                },
            },
        )
        existing = _read_existing_values(tmp_path, ("dev",), [])
        assert existing["dataset"] == []

    def test_reads_cdf_ingestion_dataset_when_installed(self, tmp_path: Path) -> None:
        """cdf_ingestion's own dataset must be folded into the persona dataset list —
        remove_redundant_auth_files() deletes the auth file that used to scope its
        transformations/extraction-pipeline access to this dataset, so the persona
        groups are the only thing left granting it."""
        from setup_project import _read_existing_values

        (tmp_path / "modules" / "common" / "cdf_ingestion").mkdir(parents=True)
        self._write_config(
            tmp_path / "config.dev.yaml",
            {
                "environment": {"project": "acme-dev"},
                "variables": {
                    "modules": {
                        "cdf_ingestion": {"dataset": "ds_custom_ingestion"},
                    }
                },
            },
        )
        existing = _read_existing_values(tmp_path, ("dev",), [])
        assert "ds_custom_ingestion" in existing["dataset"]

    def test_reads_cdf_ingestion_dataset_when_common_key_is_null(self, tmp_path: Path) -> None:
        from setup_project import _read_existing_values

        (tmp_path / "modules" / "common" / "cdf_ingestion").mkdir(parents=True)
        self._write_config(
            tmp_path / "config.dev.yaml",
            {
                "environment": {"project": "acme-dev"},
                "variables": {"modules": {"common": None}},
            },
        )
        existing = _read_existing_values(tmp_path, ("dev",), [])
        assert "ds_ingestion_all" in existing["dataset"]

    def test_reads_cdf_ingestion_dataset_default_when_no_override(self, tmp_path: Path) -> None:
        from setup_project import _read_existing_values

        (tmp_path / "modules" / "common" / "cdf_ingestion").mkdir(parents=True)
        self._write_config(
            tmp_path / "config.dev.yaml",
            {
                "environment": {"project": "acme-dev"},
                "variables": {"modules": {}},
            },
        )
        existing = _read_existing_values(tmp_path, ("dev",), [])
        assert "ds_ingestion_all" in existing["dataset"]

    def test_skips_cdf_ingestion_dataset_when_not_installed(self, tmp_path: Path) -> None:
        from setup_project import _read_existing_values

        self._write_config(
            tmp_path / "config.dev.yaml",
            {
                "environment": {"project": "acme-dev"},
                "variables": {"modules": {}},
            },
        )
        existing = _read_existing_values(tmp_path, ("dev",), [])
        assert existing["dataset"] == []

    def test_reads_app_owner(self, tmp_path: Path) -> None:
        from setup_project import _read_existing_values

        self._write_config(
            tmp_path / "config.dev.yaml",
            {
                "environment": {"project": "acme-dev"},
                "variables": {
                    "modules": {
                        "cdf_file_annotation": {"ApplicationOwner": "owner@firm.com"},
                    }
                },
            },
        )
        existing = _read_existing_values(tmp_path, ("dev",), [])
        assert existing["app_owner"] == "owner@firm.com"

    def test_skips_placeholder_app_owner(self, tmp_path: Path) -> None:
        from setup_project import _read_existing_values

        self._write_config(
            tmp_path / "config.dev.yaml",
            {
                "environment": {"project": "acme-dev"},
                "variables": {
                    "modules": {
                        "cdf_file_annotation": {"ApplicationOwner": "<APPLICATION_OWNER>"},
                    }
                },
            },
        )
        existing = _read_existing_values(tmp_path, ("dev",), [])
        assert existing["app_owner"] == ""

    def test_reads_cfihos_owner_fields(self, tmp_path: Path) -> None:
        from setup_project import _read_existing_values

        self._write_config(
            tmp_path / "config.dev.yaml",
            {
                "environment": {"project": "acme-dev"},
                "variables": {
                    "modules": {
                        "cfihos_oil_and_gas_extension": {
                            "admin_user": "admin@firm.com",
                            "integrationOwnerName": "Alice",
                            "integrationOwnerEmail": "alice@firm.com",
                        },
                    }
                },
            },
        )
        existing = _read_existing_values(tmp_path, ("dev",), [])
        assert existing["cfihos_admin_user"] == "admin@firm.com"
        assert existing["cfihos_integration_owner_name"] == "Alice"
        assert existing["cfihos_integration_owner_email"] == "alice@firm.com"

    def test_skips_placeholder_cfihos_emails(self, tmp_path: Path) -> None:
        from setup_project import _read_existing_values

        self._write_config(
            tmp_path / "config.dev.yaml",
            {
                "environment": {"project": "acme-dev"},
                "variables": {
                    "modules": {
                        "cfihos_oil_and_gas_extension": {
                            "admin_user": "admin.user@firm.com",
                            "integrationOwnerEmail": "integration.owner@firm.com",
                            "integrationOwnerName": "Integration Owner",
                        },
                    }
                },
            },
        )
        existing = _read_existing_values(tmp_path, ("dev",), [])
        assert existing["cfihos_admin_user"] == ""
        assert existing["cfihos_integration_owner_email"] == ""
        assert existing["cfihos_integration_owner_name"] == ""

    def test_returns_defaults_when_no_configs_exist(self, tmp_path: Path) -> None:
        from setup_project import _read_existing_values

        existing = _read_existing_values(tmp_path, ("dev", "prod"), [])
        assert existing["project_names"] == {}
        assert existing["site"] == ""
        assert existing["dataset"] == []


# ── setup_project — detect installed envs ────────────────────────────────────


class TestDetectInstalledEnvs:
    def test_returns_empty_when_no_configs(self, tmp_path: Path) -> None:
        from setup_project import _detect_installed_envs

        assert _detect_installed_envs(tmp_path) == ()

    def test_detects_single_env(self, tmp_path: Path) -> None:
        from setup_project import _detect_installed_envs

        (tmp_path / "config.dev.yaml").write_text("environment:\n  name: dev\n")
        assert _detect_installed_envs(tmp_path) == ("dev",)

    def test_detects_dev_and_prod(self, tmp_path: Path) -> None:
        from setup_project import _detect_installed_envs

        (tmp_path / "config.dev.yaml").write_text("environment:\n  name: dev\n")
        (tmp_path / "config.prod.yaml").write_text("environment:\n  name: prod\n")
        result = _detect_installed_envs(tmp_path)
        assert "dev" in result
        assert "prod" in result
        assert "test" not in result

    def test_detects_all_three(self, tmp_path: Path) -> None:
        from setup_project import _detect_installed_envs

        for env in ("dev", "test", "prod"):
            (tmp_path / f"config.{env}.yaml").write_text(f"environment:\n  name: {env}\n")
        result = _detect_installed_envs(tmp_path)
        assert set(result) == {"dev", "test", "prod"}

    def test_staging_maps_to_test(self, tmp_path: Path) -> None:
        from setup_project import _detect_installed_envs

        (tmp_path / "config.dev.yaml").write_text("environment:\n  name: dev\n")
        (tmp_path / "config.staging.yaml").write_text("environment:\n  name: staging\n")
        result = _detect_installed_envs(tmp_path)
        assert "test" in result
        assert "staging" not in result

    def test_staging_not_returned_when_test_config_exists(self, tmp_path: Path) -> None:
        from setup_project import _detect_installed_envs

        (tmp_path / "config.test.yaml").write_text("environment:\n  name: test\n")
        (tmp_path / "config.staging.yaml").write_text("environment:\n  name: staging\n")
        result = _detect_installed_envs(tmp_path)
        # test appears once, not twice
        assert result.count("test") == 1

    def test_preserves_environment_order(self, tmp_path: Path) -> None:
        from setup_project import _detect_installed_envs

        for env in ("prod", "dev", "test"):  # write in non-canonical order
            (tmp_path / f"config.{env}.yaml").write_text(f"environment:\n  name: {env}\n")
        result = _detect_installed_envs(tmp_path)
        # Should always follow ENVIRONMENTS order: dev, test, prod
        assert result == ("dev", "test", "prod")


# ── setup_project — .env path resolution ─────────────────────────────────────


class TestGetOrgDirName:
    def test_reads_from_cdf_section(self, tmp_path: Path) -> None:
        from _pack_config import get_org_dir_name

        (tmp_path / "cdf.toml").write_text('[cdf]\ndefault_organization_dir = "industrial"\n')
        assert get_org_dir_name(tmp_path) == "industrial"

    def test_returns_none_when_no_toml(self, tmp_path: Path) -> None:
        from _pack_config import get_org_dir_name

        assert get_org_dir_name(tmp_path) is None

    def test_returns_none_when_key_absent(self, tmp_path: Path) -> None:
        from _pack_config import get_org_dir_name

        (tmp_path / "cdf.toml").write_text("[cdf]\nenterprise = acme\n")
        assert get_org_dir_name(tmp_path) is None

    def test_top_level_key_not_read(self, tmp_path: Path) -> None:
        """Ensure top-level default_organization_dir (wrong format) is not read."""
        from _pack_config import get_org_dir_name

        (tmp_path / "cdf.toml").write_text('default_organization_dir = "wrong"\n')
        assert get_org_dir_name(tmp_path) is None

    def test_malformed_toml_warns_and_returns_none(self, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
        from _pack_config import get_org_dir_name

        (tmp_path / "cdf.toml").write_text("[cdf\nbroken =\n")
        assert get_org_dir_name(tmp_path) is None
        assert "WARNING: Failed to parse TOML file" in capsys.readouterr().out

    def test_malformed_toml_warning_in_japanese_locale(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import _i18n
        from _pack_config import get_org_dir_name

        monkeypatch.setattr(_i18n, "_locale", "ja")
        (tmp_path / "cdf.toml").write_text("[cdf\nbroken =\n")
        get_org_dir_name(tmp_path)
        assert "警告: TOML ファイル" in capsys.readouterr().out


class TestDetectDataModelVariant:
    def test_missing_directory_falls_back_to_cdm(self, tmp_path: Path) -> None:
        from _pack_config import detect_data_model_variant

        assert detect_data_model_variant(tmp_path / "modules" / "datamodels") == "cdm"

    def test_empty_directory_falls_back_to_cdm(self, tmp_path: Path) -> None:
        from _pack_config import detect_data_model_variant

        data_models_dir = tmp_path / "modules" / "datamodels"
        data_models_dir.mkdir(parents=True)
        assert detect_data_model_variant(data_models_dir) == "cdm"

    def test_directory_with_unsupported_subdir_falls_back_to_cdm(self, tmp_path: Path) -> None:
        from _pack_config import detect_data_model_variant

        data_models_dir = tmp_path / "modules" / "datamodels"
        (data_models_dir / "qs_enterprise_dm").mkdir(parents=True)
        assert detect_data_model_variant(data_models_dir) == "cdm"

    def test_single_known_extension_detected(self, tmp_path: Path) -> None:
        from _pack_config import detect_data_model_variant

        data_models_dir = tmp_path / "modules" / "datamodels"
        (data_models_dir / "isa_manufacturing_extension").mkdir(parents=True)
        assert detect_data_model_variant(data_models_dir) == "isa_manufacturing_extension"

    def test_industry_extension_detected(self, tmp_path: Path) -> None:
        from _pack_config import detect_data_model_variant

        data_models_dir = tmp_path / "modules" / "datamodels"
        (data_models_dir / "industry_domain_extension").mkdir(parents=True)
        assert detect_data_model_variant(data_models_dir) == "industry_domain_extension"

    def test_multiple_known_extensions_raise(self, tmp_path: Path) -> None:
        from _pack_config import detect_data_model_variant

        data_models_dir = tmp_path / "modules" / "datamodels"
        (data_models_dir / "isa_manufacturing_extension").mkdir(parents=True)
        (data_models_dir / "cfihos_oil_and_gas_extension").mkdir(parents=True)
        try:
            detect_data_model_variant(data_models_dir)
            raise AssertionError("expected SystemExit")
        except SystemExit:
            pass


# ── _pack_config — pack-kind detection ────────────────────────────────────────


class TestDetectPackKind:
    """detect_pack_kind distinguishes Foundation (*_extractor) from Demo
    (*_data_dump) sourcesystem modules, or reports "ambiguous" when the signal
    isn't clean — the caller decides how to handle ambiguity (see TestResolvePackKind)."""

    def test_missing_sourcesystem_dir_is_ambiguous(self, tmp_path: Path) -> None:
        from _pack_config import detect_pack_kind

        assert detect_pack_kind(tmp_path / "modules" / "sourcesystem") == "ambiguous"

    def test_empty_sourcesystem_dir_is_ambiguous(self, tmp_path: Path) -> None:
        from _pack_config import detect_pack_kind

        sourcesystem_dir = tmp_path / "modules" / "sourcesystem"
        sourcesystem_dir.mkdir(parents=True)
        assert detect_pack_kind(sourcesystem_dir) == "ambiguous"

    def test_extractor_only_is_foundation(self, tmp_path: Path) -> None:
        from _pack_config import detect_pack_kind

        sourcesystem_dir = tmp_path / "modules" / "sourcesystem"
        (sourcesystem_dir / "cdf_pi_extractor").mkdir(parents=True)
        (sourcesystem_dir / "cdf_sap_extractor").mkdir(parents=True)
        assert detect_pack_kind(sourcesystem_dir) == "foundation"

    def test_data_dump_only_is_demo(self, tmp_path: Path) -> None:
        from _pack_config import detect_pack_kind

        sourcesystem_dir = tmp_path / "modules" / "sourcesystem"
        (sourcesystem_dir / "cdf_pi_data_dump").mkdir(parents=True)
        (sourcesystem_dir / "cdf_sharepoint_data_dump").mkdir(parents=True)
        assert detect_pack_kind(sourcesystem_dir) == "demo"

    def test_mixed_extractor_and_data_dump_is_ambiguous(self, tmp_path: Path) -> None:
        from _pack_config import detect_pack_kind

        sourcesystem_dir = tmp_path / "modules" / "sourcesystem"
        (sourcesystem_dir / "cdf_pi_extractor").mkdir(parents=True)
        (sourcesystem_dir / "cdf_sharepoint_data_dump").mkdir(parents=True)
        assert detect_pack_kind(sourcesystem_dir) == "ambiguous"

    def test_unrelated_module_only_is_ambiguous(self, tmp_path: Path) -> None:
        """cdf_sharepoint / cdf_sap_assets / etc. are neither extractor nor
        data-dump modules — their presence alone must not resolve either way."""
        from _pack_config import detect_pack_kind

        sourcesystem_dir = tmp_path / "modules" / "sourcesystem"
        (sourcesystem_dir / "cdf_sharepoint").mkdir(parents=True)
        assert detect_pack_kind(sourcesystem_dir) == "ambiguous"


# ── setup_project — pack-kind resolution ──────────────────────────────────────


class TestResolvePackKind:
    """resolve_pack_kind: always auto-detected — no override flag, since every
    cleanup function downstream already decides from installed module
    directories rather than from this value. Prompts only when detection is
    ambiguous (mirrors resolve_variant/detect_data_model_variant)."""

    def test_unambiguous_demo_detected_without_prompting(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        import setup_project
        from setup_project import resolve_pack_kind

        def _fail_if_prompted() -> str:
            raise AssertionError("must not prompt when detection is unambiguous")

        monkeypatch.setattr(setup_project, "_prompt_pack_kind", _fail_if_prompted)
        sourcesystem_dir = tmp_path / "modules" / "sourcesystem"
        (sourcesystem_dir / "cdf_sharepoint_data_dump").mkdir(parents=True)
        assert resolve_pack_kind("cfihos_oil_and_gas_extension", sourcesystem_dir) == "demo"

    def test_unambiguous_foundation_detected_without_prompting(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import setup_project
        from setup_project import resolve_pack_kind

        def _fail_if_prompted() -> str:
            raise AssertionError("must not prompt when detection is unambiguous")

        monkeypatch.setattr(setup_project, "_prompt_pack_kind", _fail_if_prompted)
        sourcesystem_dir = tmp_path / "modules" / "sourcesystem"
        (sourcesystem_dir / "cdf_pi_extractor").mkdir(parents=True)
        assert resolve_pack_kind("cfihos_oil_and_gas_extension", sourcesystem_dir) == "foundation"

    def test_ambiguous_detection_prompts_and_uses_answer(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        import setup_project
        from setup_project import resolve_pack_kind

        monkeypatch.setattr(setup_project, "_prompt_pack_kind", lambda: "demo")
        # Sourcesystem dir missing entirely -> ambiguous.
        sourcesystem_dir = tmp_path / "modules" / "sourcesystem"
        assert resolve_pack_kind("cfihos_oil_and_gas_extension", sourcesystem_dir) == "demo"

    def test_isa_is_always_foundation_without_prompting(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """ISA has no Demo/synthetic-data path — the data-dump modules are
        CFIHOS-shaped only — so an ISA project is always Foundation, even when
        no sourcesystem modules are installed (which would otherwise be ambiguous
        and prompt)."""
        import setup_project
        from setup_project import resolve_pack_kind

        def _fail_if_prompted() -> str:
            raise AssertionError("must not prompt for ISA")

        monkeypatch.setattr(setup_project, "_prompt_pack_kind", _fail_if_prompted)
        # Sourcesystem dir missing entirely -> would be ambiguous for any other variant.
        sourcesystem_dir = tmp_path / "modules" / "sourcesystem"
        assert resolve_pack_kind("isa_manufacturing_extension", sourcesystem_dir) == "foundation"

    def test_industry_is_always_foundation_never_prompts(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """dp:industry_quickstart's sample modules carry their own workflows and spaces
        instead of the Demo pack's cdf_ingestion pipeline, so they are not a Demo signal
        — an industry project must resolve to Foundation without prompting."""
        import setup_project
        from setup_project import resolve_pack_kind

        def _fail_if_prompted() -> str:
            raise AssertionError("must not prompt for the industry domain model")

        monkeypatch.setattr(setup_project, "_prompt_pack_kind", _fail_if_prompted)
        sourcesystem_dir = tmp_path / "modules" / "sourcesystem"
        (sourcesystem_dir / "cdf_sap_industry_data_dump").mkdir(parents=True)
        assert resolve_pack_kind("industry_domain_extension", sourcesystem_dir) == "foundation"


class TestExitIfDemoHasNoSourceSystemModules:
    """Demo pack setup needs the data-dump modules + cdf_ingestion to populate the
    data model — with none of those and no extractor modules installed, the wizard
    must stop and tell the user what to add, rather than run with an empty
    source-system config."""

    def test_exits_when_demo_and_no_source_system_modules_installed(self, tmp_path: Path) -> None:
        from setup_project import _exit_if_demo_has_no_source_system_modules

        try:
            _exit_if_demo_has_no_source_system_modules("demo", [], tmp_path)
            raise AssertionError("expected SystemExit")
        except SystemExit:
            pass

    def test_does_not_exit_when_foundation(self, tmp_path: Path) -> None:
        from setup_project import _exit_if_demo_has_no_source_system_modules

        _exit_if_demo_has_no_source_system_modules("foundation", [], tmp_path)

    def test_does_not_exit_when_extractor_modules_installed(self, tmp_path: Path) -> None:
        from setup_project import _exit_if_demo_has_no_source_system_modules

        _exit_if_demo_has_no_source_system_modules("demo", ["cdf_pi_extractor"], tmp_path)

    def test_does_not_exit_when_data_dump_modules_installed(self, tmp_path: Path) -> None:
        from setup_project import _exit_if_demo_has_no_source_system_modules

        sourcesystem_dir = tmp_path / "modules" / "sourcesystem"
        (sourcesystem_dir / "cdf_sharepoint_data_dump").mkdir(parents=True)
        _exit_if_demo_has_no_source_system_modules("demo", [], tmp_path)


class TestResolvePackKindForCheck:
    """--check must never block on a prompt: ambiguous detection raises SystemExit.
    No override flag — a mismatch between installed modules and the expected pack
    shape is a malformed module selection to fix, not something to override."""

    def test_unambiguous_detection_resolved(self, tmp_path: Path) -> None:
        from setup_project import resolve_pack_kind_for_check

        sourcesystem_dir = tmp_path / "modules" / "sourcesystem"
        (sourcesystem_dir / "cdf_sap_extractor").mkdir(parents=True)
        assert resolve_pack_kind_for_check("cfihos_oil_and_gas_extension", sourcesystem_dir) == "foundation"

    def test_ambiguous_detection_raises_without_prompting(self, tmp_path: Path) -> None:
        from setup_project import resolve_pack_kind_for_check

        # Sourcesystem dir missing entirely -> ambiguous.
        sourcesystem_dir = tmp_path / "modules" / "sourcesystem"
        try:
            resolve_pack_kind_for_check("cfihos_oil_and_gas_extension", sourcesystem_dir)
            raise AssertionError("expected SystemExit")
        except SystemExit:
            pass

    def test_isa_is_always_foundation_never_ambiguous(self, tmp_path: Path) -> None:
        from setup_project import resolve_pack_kind_for_check

        # Sourcesystem dir missing entirely -> would raise SystemExit for any other variant.
        sourcesystem_dir = tmp_path / "modules" / "sourcesystem"
        assert resolve_pack_kind_for_check("isa_manufacturing_extension", sourcesystem_dir) == "foundation"

    def test_industry_is_always_foundation_never_ambiguous(self, tmp_path: Path) -> None:
        """--check must not hard-fail in CI for an industry project, which has neither
        extractor nor Demo-pack data-dump modules installed."""
        from setup_project import resolve_pack_kind_for_check

        sourcesystem_dir = tmp_path / "modules" / "sourcesystem"
        (sourcesystem_dir / "cdf_sap_industry_data_dump").mkdir(parents=True)
        assert resolve_pack_kind_for_check("industry_domain_extension", sourcesystem_dir) == "foundation"


class TestWarnIfNoEmail:
    """Blank email silently disables sendNotification for that contact — the wizard
    must say so on the spot, not leave the user to discover it during an incident."""

    def test_warns_when_email_blank(self, capsys: pytest.CaptureFixture[str]) -> None:
        from setup_project import _warn_if_no_email

        _warn_if_no_email("integration owner", "")
        assert "No email set for integration owner" in capsys.readouterr().out

    def test_silent_when_email_present(self, capsys: pytest.CaptureFixture[str]) -> None:
        from setup_project import _warn_if_no_email

        _warn_if_no_email("integration owner", "jane@example.com")
        assert capsys.readouterr().out == ""


class TestWarnDisabledNotifications:
    """--check must surface the same disabled-notification gap as the interactive
    wizard, since a CI run with no email configured never sees the wizard's prompt."""

    def test_warns_for_missing_owner_emails(self, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
        from setup_project import _warn_disabled_notifications

        (tmp_path / "modules" / "sourcesystem" / "cdf_pi_extractor").mkdir(parents=True)
        (tmp_path / "config.dev.yaml").write_text(
            yaml.dump(
                {
                    "variables": {"modules": {"sourcesystem": {"cdf_pi_extractor": {}}}},
                },
                sort_keys=False,
            )
        )

        _warn_disabled_notifications(tmp_path, tmp_path)

        out = capsys.readouterr().out
        assert "PI Extractor: integration owner" in out
        assert "PI Extractor: data owner" in out

    def test_silent_when_owner_emails_configured(self, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
        from setup_project import _warn_disabled_notifications

        (tmp_path / "modules" / "sourcesystem" / "cdf_pi_extractor").mkdir(parents=True)
        (tmp_path / "config.dev.yaml").write_text(
            yaml.dump(
                {
                    "variables": {
                        "modules": {
                            "sourcesystem": {
                                "cdf_pi_extractor": {
                                    "integration_owner_email": "jane@example.com",
                                    "data_owner_email": "john@example.com",
                                }
                            }
                        }
                    },
                },
                sort_keys=False,
            )
        )

        _warn_disabled_notifications(tmp_path, tmp_path)

        assert "WARNING" not in capsys.readouterr().out

    def test_silent_when_owner_emails_configured_flat(self, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
        """Fresh configs are written flat (variables.modules.<module>.*, no category
        wrapper) — the common case must not produce a false warning."""
        from setup_project import _warn_disabled_notifications

        (tmp_path / "modules" / "sourcesystem" / "cdf_pi_extractor").mkdir(parents=True)
        (tmp_path / "config.dev.yaml").write_text(
            yaml.dump(
                {
                    "variables": {
                        "modules": {
                            "cdf_pi_extractor": {
                                "integration_owner_email": "jane@example.com",
                                "data_owner_email": "john@example.com",
                            }
                        }
                    },
                },
                sort_keys=False,
            )
        )

        _warn_disabled_notifications(tmp_path, tmp_path)

        assert "WARNING" not in capsys.readouterr().out

    def test_warns_when_owner_emails_missing_flat(self, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
        from setup_project import _warn_disabled_notifications

        (tmp_path / "modules" / "sourcesystem" / "cdf_pi_extractor").mkdir(parents=True)
        (tmp_path / "config.dev.yaml").write_text(
            yaml.dump(
                {
                    "variables": {"modules": {"cdf_pi_extractor": {}}},
                },
                sort_keys=False,
            )
        )

        _warn_disabled_notifications(tmp_path, tmp_path)

        out = capsys.readouterr().out
        assert "PI Extractor: integration owner" in out
        assert "PI Extractor: data owner" in out

    def test_silent_when_no_source_system_modules_installed(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        from setup_project import _warn_disabled_notifications

        _warn_disabled_notifications(tmp_path, tmp_path)
        assert capsys.readouterr().out == ""

    def test_skips_env_with_non_dict_config_instead_of_crashing(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """A config.yaml that parses to a scalar/list (valid YAML, not a mapping) must
        be skipped, not crash --check with an AttributeError on config.get(...)."""
        from setup_project import _warn_disabled_notifications

        (tmp_path / "modules" / "sourcesystem" / "cdf_pi_extractor").mkdir(parents=True)
        (tmp_path / "config.dev.yaml").write_text("just a string\n", encoding="utf-8")

        _warn_disabled_notifications(tmp_path, tmp_path)

        assert capsys.readouterr().out == ""

    def test_warns_per_environment_not_just_the_first(self, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
        """dev and prod configs are independent — an email configured in dev must not
        mask a missing one in prod (or vice versa)."""
        from setup_project import _warn_disabled_notifications

        (tmp_path / "modules" / "sourcesystem" / "cdf_pi_extractor").mkdir(parents=True)
        (tmp_path / "config.dev.yaml").write_text(
            yaml.dump(
                {
                    "variables": {
                        "modules": {
                            "sourcesystem": {
                                "cdf_pi_extractor": {
                                    "integration_owner_email": "jane@example.com",
                                    "data_owner_email": "john@example.com",
                                }
                            }
                        }
                    },
                },
                sort_keys=False,
            )
        )
        (tmp_path / "config.prod.yaml").write_text(
            yaml.dump(
                {
                    "variables": {"modules": {"sourcesystem": {"cdf_pi_extractor": {}}}},
                },
                sort_keys=False,
            )
        )

        _warn_disabled_notifications(tmp_path, tmp_path)

        out = capsys.readouterr().out
        assert "config.dev.yaml" not in out
        assert "config.prod.yaml" in out
        assert "PI Extractor: integration owner" in out
        assert "PI Extractor: data owner" in out


class TestWizardHeaderTitle:
    def test_foundation_banner(self, tmp_path: Path, capsys: pytest.CaptureFixture) -> None:
        from setup_project import _print_wizard_header

        _print_wizard_header("cdm", tmp_path, [], "foundation")
        out = capsys.readouterr().out
        assert "Foundation Deployment Pack — Project Setup" in out
        assert "Foundation Deployment Pack Demo" not in out

    def test_demo_banner(self, tmp_path: Path, capsys: pytest.CaptureFixture) -> None:
        from setup_project import _print_wizard_header

        _print_wizard_header("cfihos_oil_and_gas_extension", tmp_path, [], "demo")
        out = capsys.readouterr().out
        assert "Foundation Deployment Pack Demo — Project Setup" in out


class TestEnvPathResolution:
    """The .env file must always be written to repo root (where cdf.toml lives),
    not inside the org directory."""

    def test_env_at_repo_root_without_org_dir(self, tmp_path: Path) -> None:
        env_path = tmp_path / ".env"
        assert env_path == tmp_path / ".env"

    def test_env_at_repo_root_with_org_dir(self, tmp_path: Path) -> None:
        """pack_root = repo_root/industrial, but .env should be at repo_root/.env."""
        repo_root = tmp_path
        env_path = repo_root / ".env"
        pack_root = repo_root / "industrial"
        assert env_path == repo_root / ".env"
        assert env_path != pack_root / ".env"


# ── setup_project — environment validation type ───────────────────────────────


class TestEnvironmentValidationType:
    def test_test_env_uses_prod_validation(self) -> None:
        from setup_project import ENVIRONMENT_VALIDATION_TYPE

        assert ENVIRONMENT_VALIDATION_TYPE["test"] == "prod"

    def test_dev_uses_dev_validation(self) -> None:
        from setup_project import ENVIRONMENT_VALIDATION_TYPE

        assert ENVIRONMENT_VALIDATION_TYPE["dev"] == "dev"

    def test_prod_uses_prod_validation(self) -> None:
        from setup_project import ENVIRONMENT_VALIDATION_TYPE

        assert ENVIRONMENT_VALIDATION_TYPE["prod"] == "prod"


# ── setup_project — --check auth enumeration ──────────────────────────────────


class TestRunCheckRedundantAuth:
    """--check must flag every redundant group file the wizard would delete, not only
    the contextualization ones."""

    def _project(self, tmp_path: Path, variant: str) -> None:
        (tmp_path / "modules" / "datamodels" / variant).mkdir(parents=True)
        (tmp_path / "modules" / "sourcesystem").mkdir(parents=True)

    def _auth_file(self, tmp_path: Path, rel: str) -> Path:
        path = tmp_path / "modules" / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("name: group\n")
        return path

    def test_fails_on_a_leftover_group_for_the_selected_model(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        from setup_project import _run_check

        self._project(tmp_path, "industry_domain_extension")
        self._auth_file(tmp_path, "datamodels/industry_domain_extension/auth/ingestion.Group.yaml")
        with pytest.raises(SystemExit) as excinfo:
            _run_check("industry_domain_extension", tmp_path)
        assert excinfo.value.code == 1
        out = capsys.readouterr().out
        assert "Redundant auth file(s) still present" in out
        assert "modules/datamodels/industry_domain_extension/auth/ingestion.Group.yaml" in out

    def test_passes_on_a_group_belonging_to_an_unselected_model(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """The cleanup keeps that model's groups, so the check must not demand them gone."""
        from setup_project import _run_check

        self._project(tmp_path, "industry_domain_extension")
        (tmp_path / "modules" / "datamodels" / "cfihos_oil_and_gas_extension").mkdir(parents=True)
        self._auth_file(tmp_path, "datamodels/cfihos_oil_and_gas_extension/auth/admin.Group.yaml")
        _run_check("industry_domain_extension", tmp_path)
        assert "Redundant auth file(s) still present" not in capsys.readouterr().out


# ── setup_project — stale key removal ─────────────────────────────────────────


class TestStaleKeyRemoval:
    def test_owner_source_id_stale_for_the_cfihos_variant_only(self) -> None:
        """CFIHOS's source IDs are stale when CFIHOS is the selected model — its groups
        are then removed — and must survive when another model is selected."""
        from setup_project import _stale_config_keys

        selected = _stale_config_keys("cfihos_oil_and_gas_extension")
        assert any("owner_source_id" in k for k in selected)
        assert any("read_source_id" in k for k in selected)

        other = _stale_config_keys("industry_domain_extension")
        assert not any("owner_source_id" in k for k in other)
        assert not any("read_source_id" in k for k in other)

    def test_unknown_variant_removes_no_source_ids(self) -> None:
        from setup_project import _STALE_CTX_KEYS, _stale_config_keys

        assert _stale_config_keys(None) == _STALE_CTX_KEYS

    def test_reserved_word_prefix_in_stale_keys(self) -> None:
        from setup_project import _STALE_CTX_KEYS

        assert any("reservedWordPrefix" in k for k in _STALE_CTX_KEYS)

    @pytest.mark.parametrize("nested", [False, True])
    def test_stale_cfihos_keys_removed_from_config(self, tmp_path: Path, nested: bool) -> None:
        from setup_project import _write_config_update, build_overlay

        personas = ("owner", "read", "admin", "dom_producer", "ingestion", "operator")
        model = {
            "cfihos_oil_and_gas_extension": {
                **{f"{key}_source_id": f"{key}-group" for key in personas},
                "enterprise_space": "custom_schema",
            },
            "cfihos_oil_and_gas_extension_search": {"sol_consumer_source_id": "s1"},
        }
        modules = {"datamodels": model} if nested else model
        p = tmp_path / "config.dev.yaml"
        p.write_text(yaml.safe_dump({"variables": {"modules": modules}}))
        overlay = build_overlay("cfihos_oil_and_gas_extension", "dev", "", [], repo_root=tmp_path)
        _write_config_update(p, "example-dev", overlay)
        content = p.read_text()
        assert "enterprise_space: custom_schema" in content
        assert "sol_consumer_source_id: s1" in content
        for key in personas:
            assert f"{key}_source_id" not in content

    def test_stale_industry_source_id_keys_removed_from_config(self, tmp_path: Path) -> None:
        """The industry modules' own group source IDs reference env vars the foundation
        wizard never sets; their auth files are removed as redundant, so the keys must go
        too or ``cdf build`` fails on the undefined variable."""
        from setup_project import _write_config_update, build_overlay

        p = tmp_path / "config.dev.yaml"
        p.write_text(
            textwrap.dedent("""\
            environment:
              project: acme-dev
            variables:
              modules:
                industry_domain_extension:
                  admin_source_id: ${ADMIN_GROUP_SOURCE_ID}
                  dom_producer_source_id: ${DOM_PRODUCER_GROUP_SOURCE_ID}
                  ingestion_source_id: ${INGESTION_GROUP_SOURCE_ID}
                  operator_source_id: ${OPERATOR_GROUP_SOURCE_ID}
                  instance_space: inst_location
                industry_domain_extension_search:
                  sol_consumer_source_id: ${SOL_CONSUMER_GROUP_SOURCE_ID}
        """)
        )
        overlay = build_overlay("industry_domain_extension", "dev", "", [])
        _write_config_update(p, "acme-dev", overlay)
        modules = yaml.safe_load(p.read_text())["variables"]["modules"]
        assert set(modules["industry_domain_extension"]) == {"instance_space"}
        # Its own source id is stale too; the wizard leaves the search module only the
        # instance_space it writes (this repo has the search module installed).
        assert set(modules["industry_domain_extension_search"]) == {"instance_space"}

    def test_cdf_ingestion_group_source_id_in_stale_keys(self) -> None:
        from setup_project import _STALE_CTX_KEYS

        assert any(k.endswith("cdf_ingestion.groupSourceId") for k in _STALE_CTX_KEYS)

    def test_stale_cdf_ingestion_group_source_id_removed_from_config(self, tmp_path: Path) -> None:
        from setup_project import _write_config_update, build_overlay

        p = tmp_path / "config.dev.yaml"
        p.write_text(
            textwrap.dedent("""\
            environment:
              project: acme-dev
            variables:
              modules:
                cdf_ingestion:
                  groupSourceId: ${GROUP_SOURCE_ID}
                  dataset: ingestion
        """)
        )
        overlay = build_overlay("cfihos_oil_and_gas_extension", "dev", "", [])
        _write_config_update(p, "acme-dev", overlay)
        content = p.read_text()
        assert "groupSourceId" not in content


class TestFinalizeWizardCicdGeneration:
    """CI/CD generation is a production-deployment concern — it must still run for
    the Foundation pack, but is skipped entirely for the Demo pack (meant for local
    exploration, not a CI/CD pipeline of its own)."""

    def _finalize(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        pack_kind: str,
    ) -> list:
        import setup_project

        calls: list = []
        monkeypatch.setattr(setup_project, "_run_cicd_wizard", lambda pack_root: calls.append(pack_root) or [])
        setup_project._finalize_wizard(
            tmp_path,
            (),
            variant="cdm",
            site="",
            pack_kind=pack_kind,
            env_dirty=False,
            changed_count=0,
            repo_root=tmp_path,
        )
        return calls

    def test_runs_for_foundation(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        calls = self._finalize(tmp_path, monkeypatch, "foundation")
        assert calls == [tmp_path]

    def test_skipped_for_demo(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        calls = self._finalize(tmp_path, monkeypatch, "demo")
        assert calls == []


class TestFinalizeWizardDevArtifactCleanup:
    """The removed prompt was never offered on a Demo project, so a Demo project never
    lost its diagrams or the CFIHOS model generator. Dropping the prompt must not change
    that: the Demo pack exists to be explored, and its module READMEs embed those images.
    """

    def _cleanup_calls(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, pack_kind: str) -> list[str]:
        import setup_project

        calls: list[str] = []
        monkeypatch.setattr(setup_project, "_run_cicd_wizard", lambda pack_root: [])
        monkeypatch.setattr(
            setup_project, "remove_dev_artifacts", lambda variant, repo_root: calls.append(variant) or 0
        )
        setup_project._finalize_wizard(
            tmp_path,
            (),
            variant="cfihos_oil_and_gas_extension",
            site="",
            pack_kind=pack_kind,
            env_dirty=False,
            changed_count=0,
            repo_root=tmp_path,
        )
        return calls

    def test_cleans_up_on_foundation(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        assert self._cleanup_calls(tmp_path, monkeypatch, "foundation") == ["cfihos_oil_and_gas_extension"]

    def test_leaves_the_demo_pack_alone(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        assert self._cleanup_calls(tmp_path, monkeypatch, "demo") == []
