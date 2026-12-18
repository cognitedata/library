"""Check standalone CFIHOS permissions against the datasets owning the resources."""

from pathlib import Path

import pytest
import yaml
from pydantic import AliasPath, BaseModel, Field

MODULES = Path(__file__).resolve().parents[1] / "modules"
ENTERPRISE = MODULES / "datamodels" / "cfihos_oil_and_gas_extension"


class DomainDefaults(BaseModel):
    dataset_external_id: str


class PipelineDefaults(DomainDefaults):
    workflow_dataset_external_id: str


class WorkflowDefaults(BaseModel):
    dataset: str


class DatasetGrant(BaseModel):
    actions: set[str]
    ids: list[str] = Field(validation_alias=AliasPath("scope", "datasetScope", "ids"))


class Capability(BaseModel):
    workflows: DatasetGrant | None = Field(default=None, alias="workflowOrchestrationAcl")
    transformations: DatasetGrant | None = Field(default=None, alias="transformationsAcl")


class Group(BaseModel):
    capabilities: list[Capability]


@pytest.mark.parametrize("persona", ["operator", "ingestion"])
def test_pipeline_dataset_scopes(persona: str) -> None:
    workflow = MODULES / "common" / "cdf_ingestion" / "default.config.yaml"
    workflow_dataset = WorkflowDefaults.model_validate(yaml.safe_load(workflow.read_text(encoding="utf-8"))).dataset
    config = ENTERPRISE / "default.config.yaml"
    defaults = PipelineDefaults.model_validate(yaml.safe_load(config.read_text(encoding="utf-8")))
    for source in ("sap", "pi", "sharepoint"):
        dump = MODULES / "sourcesystem" / f"cdf_{source}_data_dump" / "default.config.yaml"
        dump_defaults = DomainDefaults.model_validate(yaml.safe_load(dump.read_text(encoding="utf-8")))
        assert dump_defaults.dataset_external_id == defaults.dataset_external_id
    template = (ENTERPRISE / "auth" / f"{persona}.Group.yaml").read_text(encoding="utf-8")
    for key, value in defaults.model_dump().items():
        template = template.replace("{{" + key + "}}", value)
    group = Group.model_validate(yaml.safe_load(template))
    (workflow_grant,) = [acl.workflows for acl in group.capabilities if acl.workflows]
    (transform_grant,) = [acl.transformations for acl in group.capabilities if acl.transformations]
    assert workflow_grant.ids == [workflow_dataset]
    assert workflow_grant.actions == {"READ", "WRITE"}
    assert transform_grant.ids == [defaults.dataset_external_id]
    assert transform_grant.actions == ({"READ"} if persona == "operator" else {"READ", "WRITE"})
