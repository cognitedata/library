SELECT
  cast(t.externalId as string) as externalId,
  t.parent as parent,
  t.type as type,
  CASE
    WHEN max(CASE WHEN cs.externalId IS NOT NULL AND trim(cast(cs.externalId as string)) != '' THEN 1 ELSE 0 END) = 0 THEN NULL
    ELSE node_reference('{{ instance_space }}', cast(min(cs.externalId) as string))
  END as classSpecificProperties
FROM cdf_nodes('{{ enterprise_space }}', 'Tag', '{{ dm_enterprise_version }}') t
LEFT JOIN (
  SELECT externalId, space FROM cdf_nodes('{{ enterprise_space }}', 'Compressor', '{{ dm_enterprise_version }}') WHERE space = '{{ instance_space }}'
  UNION ALL
  SELECT externalId, space FROM cdf_nodes('{{ enterprise_space }}', 'DrillingEquipment', '{{ dm_enterprise_version }}') WHERE space = '{{ instance_space }}'
  UNION ALL
  SELECT externalId, space FROM cdf_nodes('{{ enterprise_space }}', 'ElectricalEquipmentClass', '{{ dm_enterprise_version }}') WHERE space = '{{ instance_space }}'
  UNION ALL
  SELECT externalId, space FROM cdf_nodes('{{ enterprise_space }}', 'Enclosure', '{{ dm_enterprise_version }}') WHERE space = '{{ instance_space }}'
  UNION ALL
  SELECT externalId, space FROM cdf_nodes('{{ enterprise_space }}', 'HealthSafetyAndEnvironmentEquipmentClass', '{{ dm_enterprise_version }}') WHERE space = '{{ instance_space }}'
  UNION ALL
  SELECT externalId, space FROM cdf_nodes('{{ enterprise_space }}', 'HeatExchanger', '{{ dm_enterprise_version }}') WHERE space = '{{ instance_space }}'
  UNION ALL
  SELECT externalId, space FROM cdf_nodes('{{ enterprise_space }}', 'Infrastructure', '{{ dm_enterprise_version }}') WHERE space = '{{ instance_space }}'
  UNION ALL
  SELECT externalId, space FROM cdf_nodes('{{ enterprise_space }}', 'InstrumentEquipment', '{{ dm_enterprise_version }}') WHERE space = '{{ instance_space }}'
  UNION ALL
  SELECT externalId, space FROM cdf_nodes('{{ enterprise_space }}', 'ItAndTelecomEquipment', '{{ dm_enterprise_version }}') WHERE space = '{{ instance_space }}'
  UNION ALL
  SELECT externalId, space FROM cdf_nodes('{{ enterprise_space }}', 'MechanicalEquipmentClass', '{{ dm_enterprise_version }}') WHERE space = '{{ instance_space }}'
  UNION ALL
  SELECT externalId, space FROM cdf_nodes('{{ enterprise_space }}', 'MiscellaneousEquipment', '{{ dm_enterprise_version }}') WHERE space = '{{ instance_space }}'
  UNION ALL
  SELECT externalId, space FROM cdf_nodes('{{ enterprise_space }}', 'PipingAndPipelineEquipment', '{{ dm_enterprise_version }}') WHERE space = '{{ instance_space }}'
  UNION ALL
  SELECT externalId, space FROM cdf_nodes('{{ enterprise_space }}', 'Pump', '{{ dm_enterprise_version }}') WHERE space = '{{ instance_space }}'
  UNION ALL
  SELECT externalId, space FROM cdf_nodes('{{ enterprise_space }}', 'SubseaEquipmentClass', '{{ dm_enterprise_version }}') WHERE space = '{{ instance_space }}'
  UNION ALL
  SELECT externalId, space FROM cdf_nodes('{{ enterprise_space }}', 'Tool', '{{ dm_enterprise_version }}') WHERE space = '{{ instance_space }}'
  UNION ALL
  SELECT externalId, space FROM cdf_nodes('{{ enterprise_space }}', 'Turbine', '{{ dm_enterprise_version }}') WHERE space = '{{ instance_space }}'
  UNION ALL
  SELECT externalId, space FROM cdf_nodes('{{ enterprise_space }}', 'Valve', '{{ dm_enterprise_version }}') WHERE space = '{{ instance_space }}'
) cs
  ON cs.space = '{{ instance_space }}'
  AND cs.externalId = t.externalId
WHERE t.space = '{{ instance_space }}'
GROUP BY t.externalId, t.parent, t.type
