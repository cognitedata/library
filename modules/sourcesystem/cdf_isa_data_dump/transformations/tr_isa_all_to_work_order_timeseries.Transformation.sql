WITH workOrders AS (
  SELECT
    CAST(workOrderId AS STRING) AS external_id,
    FIRST(CAST(workOrderNumber AS STRING), true) AS workOrderNumber
  FROM `{{ raw_database_isa }}`.`isa_work_order`
  WHERE workOrderId IS NOT NULL AND workOrderId <> ''
  GROUP BY workOrderId
),
woTs AS (
  SELECT
    CAST(workOrderId AS STRING) AS external_id,
    COLLECT_SET(node_reference('{{ instance_space }}', CAST(`key` AS STRING))) AS timeSeries
  FROM `{{ raw_database_isa }}`.`isa_timeseries`
  WHERE workOrderId IS NOT NULL AND workOrderId <> ''
  GROUP BY workOrderId
)
SELECT
  woTs.external_id AS externalId,
  woTs.external_id AS workOrderId,
  workOrders.workOrderNumber AS workOrderNumber,
  woTs.timeSeries AS timeSeries
FROM woTs
JOIN workOrders ON woTs.external_id = workOrders.external_id
