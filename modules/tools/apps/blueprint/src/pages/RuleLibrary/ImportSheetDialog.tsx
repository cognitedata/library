import { Button, Flex, Title } from "@cognite/cogs.js";

export type ImportSheetDialogProps = {
  file: File;
  sheetNames: string[];
  selectedSheet: string;
  schemaError: string | null;
  actionLoading: boolean;
  onSheetChange: (sheet: string) => void;
  onContinue: () => void;
  onCancel: () => void;
};

export function ImportSheetDialog({
  file,
  sheetNames,
  selectedSheet,
  schemaError,
  actionLoading,
  onSheetChange,
  onContinue,
  onCancel,
}: ImportSheetDialogProps) {
  return (
    <div style={{ maxWidth: 560, margin: "0 auto", padding: "32px 24px" }}>
      <button
        type="button"
        onClick={onCancel}
        style={{
          display: "inline-flex",
          alignItems: "center",
          gap: 6,
          marginBottom: 20,
          background: "none",
          border: "none",
          cursor: "pointer",
          fontSize: 13,
          color: "#6b7280",
        }}
      >
        ← Back to Rule Library
      </button>
      <Title level={3} style={{ marginBottom: 4 }}>
        Choose worksheet
      </Title>
      <p style={{ margin: "0 0 16px", fontSize: 13, color: "#6b7280" }}>
        This file has multiple sheets. Select the tab that contains the rules table (with the
        required rule columns), then continue.
      </p>
      <p style={{ margin: "0 0 8px", fontSize: 12, color: "#374151" }}>
        <strong>File:</strong> {file.name}
      </p>
      <span
        style={{
          display: "block",
          marginTop: 12,
          marginBottom: 6,
          fontSize: 13,
          fontWeight: 600,
          color: "#374151",
        }}
      >
        Sheet to import
      </span>
      <select
        value={selectedSheet}
        onChange={(e) => onSheetChange(e.target.value)}
        className="block w-full max-w-[480px] px-2.5 py-2 text-sm rounded-md border border-gray-300 dark:border-border bg-background text-foreground cursor-pointer focus:outline-none focus:ring-2 focus:ring-ring focus:ring-offset-1 disabled:opacity-50"
      >
        {sheetNames.map((n) => (
          <option key={n} value={n}>
            {n}
          </option>
        ))}
      </select>
      {schemaError && (
        <div
          style={{
            marginTop: 12,
            padding: "10px 14px",
            background: "#fef2f2",
            border: "1px solid #fecaca",
            borderRadius: 6,
            fontSize: 12,
            color: "#b91c1c",
          }}
        >
          {schemaError}
        </div>
      )}
      <Flex gap={8} style={{ marginTop: 20 }}>
        <Button type="primary" loading={actionLoading} onClick={onContinue}>
          Continue
        </Button>
        <Button type="ghost" onClick={onCancel}>
          Cancel
        </Button>
      </Flex>
    </div>
  );
}
