/** Sample run configuration shipped with the dashboard; must stay valid per `parseRunConfigFile`. */
export const RUN_CONFIG_FILE_EXAMPLE_FILENAME = 'context-quality-run-config.example.yaml';

export const RUN_CONFIG_FILE_EXAMPLE_YAML = `# The data models and View.property links to measure
models:
  - model: cdf_cdm:CogniteCore:v1
    links:
      - CogniteAsset.type
      - CogniteEquipment.equipmentType
  - model: my_space:MyModel:v2
    links:
      - MyView.owner

# Entities to leave out of the measurement, so that the totals count only what should be measured. These rules are
# added to the ones the deployment has. A rule that names a field that does not exist is skipped with a warning.
# appliesTo: assets, equipment, timeSeries, files, objects3d, workOrders, notifications, annotations, or a view above.
# operator: equals, notEquals, startsWith, endsWith, contains, includes, in, greaterThan, lessThan, before, after,
#           isEmpty, isNotEmpty (which of them a field takes depends on its type).
exclusionRules:
  - label: Test assets
    appliesTo: assets
    field: name
    operator: startsWith
    value: TEST-
  - label: Not from PI
    appliesTo: timeSeries
    field: source
    operator: notEquals
    value: PI
`;

export function downloadRunConfigExampleFile(): void {
  const blob = new Blob([RUN_CONFIG_FILE_EXAMPLE_YAML], { type: 'text/yaml;charset=utf-8' });
  const url = URL.createObjectURL(blob);
  const link = document.createElement('a');
  link.href = url;
  link.download = RUN_CONFIG_FILE_EXAMPLE_FILENAME;
  link.rel = 'noopener';
  document.body.appendChild(link);
  link.click();
  link.remove();
  URL.revokeObjectURL(url);
}
