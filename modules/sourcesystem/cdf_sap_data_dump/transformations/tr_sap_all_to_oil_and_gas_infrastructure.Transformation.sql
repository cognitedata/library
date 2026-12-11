select
  cast(`key` as string) as externalId,
  cast(`name` AS STRING) AS name,
  cast(`description` AS STRING) AS description,
  cast(`fireSafe` as boolean) as fireSafe,
  cast(`thermalInsulationClass` as string) as thermalInsulationClass
from
  `{{ raw_database_sap }}`.`infrastructure`
where
  -- full reload: is_new('infrastructure', lastUpdatedTime) and
  `key` in (select `key` from `{{ raw_database_sap }}`.`tag`)
