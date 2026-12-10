-- name comes from tr_isa_all_to_isa_asset, which writes it to cdf_cdm:CogniteDescribable for the same
-- externalId. The workflow runs this overlay after that transformation (t_isatree).
WITH base AS (
  SELECT
    cast(key as string) AS external_id,
    cast(key as string) AS areaId,
    cast(parentExternalId as string) AS parentExternalId
  FROM `{{ raw_database_isa }}`.`isa_asset`
  WHERE assetSpecific = 'Area'
),
withRefs AS (
  SELECT
    external_id,
    areaId,
    CASE
      WHEN parentExternalId IS NULL OR parentExternalId = '' THEN NULL
      ELSE node_reference('{{ instance_space }}', parentExternalId)
    END AS site
  FROM base
)
SELECT
  external_id AS externalId,
  FIRST(areaId, true) AS areaId,
  FIRST(site, true) AS site
FROM withRefs
GROUP BY external_id
