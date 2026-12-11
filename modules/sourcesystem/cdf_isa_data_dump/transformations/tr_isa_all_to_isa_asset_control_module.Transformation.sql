WITH base AS (
  SELECT
    cast(key as string) AS external_id,
    cast(equipmentModuleExternalId as string) AS equipmentModuleExternalId
  FROM `{{ raw_database_isa }}`.`isa_control_module`
),
withRefs AS (
  SELECT
    external_id,
    CASE
      WHEN equipmentModuleExternalId IS NULL OR equipmentModuleExternalId = '' THEN NULL
      ELSE node_reference('{{ instance_space }}', equipmentModuleExternalId)
    END AS parent
  FROM base
)
SELECT
  external_id AS externalId,
  FIRST(parent, true) AS parent
FROM withRefs
GROUP BY external_id
