WITH equipMod AS (
  SELECT
    CAST(`key` AS STRING) AS equipModExtId,
    CAST(`key` AS STRING) AS equipModId,
    CAST(name AS STRING) AS equipModName
  FROM `{{ raw_database_isa }}`.`isa_asset`
  WHERE assetSpecific = 'EquipmentModule'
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
