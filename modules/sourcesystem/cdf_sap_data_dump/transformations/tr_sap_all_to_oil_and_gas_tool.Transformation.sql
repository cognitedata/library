select
  cast(`key` as string) as externalId,
  cast(`name` AS STRING) AS name,
  cast(`description` AS STRING) AS description,
  cast(`explosionProtectionGasGroup` as string) as explosionProtectionGasGroup,
  cast(`explosionProtectionZone` as string) as explosionProtectionZone,
  cast(`lowerLimitDesignTemperature` as float) as lowerLimitDesignTemperature,
  cast(`pressureEquipmentCategory` as string) as pressureEquipmentCategory,
  cast(`upperLimitDesignPressure` as float) as upperLimitDesignPressure,
  cast(`upperLimitDesignTemperature` as float) as upperLimitDesignTemperature
from
  `{{ raw_database_sap }}`.`tool`
where
  -- full reload: is_new('tool', lastUpdatedTime) and
  `key` in (select `key` from `{{ raw_database_sap }}`.`tag`)
