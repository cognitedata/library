WITH base AS (
  SELECT
    cast(key as string) AS external_id,
    cast(name as string) AS name,
    cast(parentExternalId as string) AS parentExternalId,
    cast(description as string) AS description,
    cast(erpId as string) AS erpId
  FROM `{{ raw_database_isa }}`.`isa_asset`
),
withRefs AS (
  SELECT
    external_id,
    name,
    description,
    erpId,
    CASE
      WHEN parentExternalId IS NULL OR parentExternalId = '' THEN NULL
      ELSE node_reference('{{ instance_space }}', parentExternalId)
    END AS parent
  FROM base
)
SELECT
  external_id AS externalId,
  FIRST(name, true) AS name,
  FIRST(description, true) AS description,
  FIRST(erpId, true) AS erpId,
  FIRST(parent, true) AS parent
FROM withRefs
GROUP BY external_id
