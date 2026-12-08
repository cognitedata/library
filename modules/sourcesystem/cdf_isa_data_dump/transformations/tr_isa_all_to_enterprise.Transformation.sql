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
