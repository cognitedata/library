-- name comes from tr_isa_all_to_isa_asset, which writes it to cdf_cdm:CogniteDescribable for the same
-- externalId. The workflow runs this overlay after that transformation (t_isatree).
WITH base AS (
  SELECT
    cast(key as string) AS external_id,
    cast(key as string) AS enterpriseId
  FROM `{{ raw_database_isa }}`.`isa_asset`
  WHERE assetSpecific = 'Enterprise'
)
SELECT
  external_id AS externalId,
  FIRST(enterpriseId, true) AS enterpriseId
FROM base
GROUP BY external_id
