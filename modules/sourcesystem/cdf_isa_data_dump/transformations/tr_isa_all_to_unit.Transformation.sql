-- name comes from tr_isa_all_to_isa_asset, which writes it to cdf_cdm:CogniteDescribable for the same
-- externalId. The workflow runs this overlay after that transformation (t_isatree).
WITH base AS (
  SELECT
    cast(key as string) AS external_id,
    cast(key as string) AS unitId,
    cast(moduleClass as string) AS unitClass,
    cast(capacity as double) AS capacity,
    cast(capacityUnit as string) AS capacityUnit,
    cast(parentExternalId as string) AS parentExternalId
  FROM `{{ raw_database_isa }}`.`isa_asset`
  WHERE assetSpecific = 'Unit'
),
withRefs AS (
  SELECT
    external_id,
    unitId,
    CASE
      WHEN unitClass IS NULL OR unitClass = '' THEN NULL
      ELSE unitClass
    END AS unitClass,
    capacity,
    CASE
      WHEN capacityUnit IS NULL OR capacityUnit = '' THEN NULL
      ELSE capacityUnit
    END AS capacityUnit,
    CASE
      WHEN parentExternalId IS NULL OR parentExternalId = '' THEN NULL
      ELSE node_reference('{{ instance_space }}', parentExternalId)
    END AS processCell
  FROM base
)
SELECT
  external_id AS externalId,
  FIRST(unitId, true) AS unitId,
  FIRST(unitClass, true) AS unitClass,
  FIRST(capacity, true) AS capacity,
  FIRST(capacityUnit, true) AS capacityUnit,
  FIRST(processCell, true) AS processCell
FROM withRefs
GROUP BY external_id
