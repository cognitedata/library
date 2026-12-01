/** Client tool schemas sent with RCA agent chat requests. */

export const NAVIGATE_CAUSE_MAP_CLIENT_TOOL = {
  type: 'clientTool',
  clientTool: {
    name: 'navigate_cause_map',
    description:
      'Navigate the ISO 14224 cause map hierarchy. Call once per level (Equipment Class → Failure Mode → Failure Mechanism → Root Cause Category). For each level, evaluate EVERY item, marking relevance with a short reason. The UI animates evaluations live. Returns items at the next level.',
    parameters: {
      type: 'object',
      properties: {
        level_name: {
          type: 'string',
          description:
            'Human-readable level name (e.g. "Equipment Class", "Failure Mode")',
        },
        parent_path: {
          type: 'array',
          description:
            'Navigation path keys so far. [] at equipment class; ["cause_map_PU"] at failure mode, etc.',
          items: { type: 'string' },
        },
        evaluations: {
          type: 'array',
          description: 'Evaluation of EACH item at this level.',
          items: {
            type: 'object',
            properties: {
              key: { type: 'string' },
              label: { type: 'string' },
              relevant: { type: 'boolean' },
              reason: { type: 'string' },
            },
            required: ['key', 'label', 'relevant', 'reason'],
          },
        },
        selected_key: {
          type: 'string',
          description: 'Key of the selected relevant item to drill into',
        },
      },
      required: ['level_name', 'parent_path', 'evaluations', 'selected_key'],
    },
  },
} as const;

export const RCA_CLIENT_TOOLS = [NAVIGATE_CAUSE_MAP_CLIENT_TOOL];
