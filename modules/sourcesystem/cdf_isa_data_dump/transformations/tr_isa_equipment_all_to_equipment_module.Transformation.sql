WITH changedEquipmentModuleIds AS (
  SELECT CAST(`key` AS STRING) AS equipmentModuleId
  FROM `{{ raw_database_isa }}`.`isa_asset`
  WHERE assetSpecific = 'EquipmentModule'
  UNION
  SELECT CAST(assetExternalId AS STRING) AS equipmentModuleId
  FROM `{{ raw_database_isa }}`.`isa_equipment`
  WHERE assetExternalId IS NOT NULL AND assetExternalId <> ''
),
equipMod AS (
  SELECT
    CAST(a.`key` AS STRING) AS equipModExtId,
    CAST(a.`key` AS STRING) AS equipModId,
    CAST(a.name AS STRING) AS equipModName
  FROM `{{ raw_database_isa }}`.`isa_asset` a
  INNER JOIN changedEquipmentModuleIds c ON CAST(a.`key` AS STRING) = c.equipmentModuleId
  WHERE a.assetSpecific = 'EquipmentModule'
),
equip AS (
  SELECT
    CAST(`key` AS STRING) AS equipExtId,
    CAST(assetExternalId AS STRING) AS assetExternalId
  FROM `{{ raw_database_isa }}`.`isa_equipment`
  WHERE assetExternalId IS NOT NULL AND assetExternalId <> ''
)
SELECT
  equipMod.equipModExtId AS externalId,
  equipMod.equipModId AS equipmentModuleId,
  equipMod.equipModName AS equipmentModuleName,
  COLLECT_SET(node_reference('{{ instance_space }}', equip.equipExtId)) AS equipment
FROM equipMod
LEFT JOIN equip ON equipMod.equipModExtId = equip.assetExternalId
GROUP BY
  equipMod.equipModExtId,
  equipMod.equipModId,
  equipMod.equipModName
