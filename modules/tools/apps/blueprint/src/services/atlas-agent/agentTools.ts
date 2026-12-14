/**
 * Atlas Agent Client Tools
 *
 * Client tool schemas are sent with each Atlas request via the 'actions' parameter; the
 * agent calls them and the app's tool router executes them.
 *
 * @module agentTools
 */

export interface ClientTool {
  type: "clientTool";
  clientTool: {
    name: string;
    description: string;
    parameters: {
      type: "object";
      properties: Record<string, unknown>;
      required?: string[];
    };
  };
}

interface ToolParameter {
  type: string;
  description: string;
  enum?: string[];
  items?: Record<string, unknown>;
}

/**
 * Creates a standardized client tool definition
 */
export function createClientTool(
  name: string,
  description: string,
  properties: Record<string, ToolParameter | Record<string, unknown>>,
  required: string[] = []
): ClientTool {
  return {
    type: "clientTool",
    clientTool: {
      name,
      description,
      parameters: {
        type: "object",
        properties,
        required,
      },
    },
  };
}
