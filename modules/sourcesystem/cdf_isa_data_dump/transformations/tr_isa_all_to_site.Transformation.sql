WITH base AS (
  SELECT
    cast(key as string) AS external_id,
    cast(key as string) AS siteId,
    cast(name as string) AS siteName,
    cast(location as string) AS location,
    cast(country as string) AS country,
    cast(parentExternalId as string) AS parentExternalId
  FROM `{{ raw_database_isa }}`.`isa_asset`
  WHERE assetSpecific = 'Site'
),
withRefs AS (
  SELECT
    external_id,
    siteId,
    siteName,
    CASE
      WHEN location IS NULL OR location = '' THEN NULL
      ELSE location
    END AS location,
    CASE
      WHEN country IS NULL OR country = '' THEN NULL
      ELSE country
    END AS country,
    CASE
      WHEN parentExternalId IS NULL OR parentExternalId = '' THEN NULL
      ELSE node_reference('{{ instance_space }}', parentExternalId)
    END AS enterprise
  FROM base
)
SELECT
  external_id AS externalId,
  FIRST(siteId, true) AS siteId,
  FIRST(siteName, true) AS siteName,
  FIRST(location, true) AS location,
  FIRST(country, true) AS country,
  FIRST(enterprise, true) AS enterprise
FROM withRefs
GROUP BY external_id
