import { useSettingsViewModel } from "@/Blueprint/hooks/useSettingsViewModel";
import {
  APP_SETTINGS_DEFAULTS,
  type ResourceViewConfig,
} from "@/Blueprint/service/app-settings.service";
import { Tooltip, TooltipContent, TooltipTrigger } from "@/components/aura/tooltip";
import { useAppConfig } from "@/contexts/AppConfigContext";
import { Button, Divider, Flex } from "@cognite/cogs.js";
import { useRef, useState } from "react";

// ---------------------------------------------------------------------------
// Sub-components
// ---------------------------------------------------------------------------

function ViewConfigDisplay({ label, value }: { label: string; value: ResourceViewConfig }) {
  return (
    <div style={{ marginBottom: 24 }}>
      <h3 style={{ marginBottom: 12, fontSize: 16, fontWeight: 600 }}>{label}</h3>
      <Flex gap={12} direction="column">
        {(
          [
            ["Space", "space"],
            ["View External ID", "externalId"],
            ["Version", "version"],
          ] as const
        ).map(([fieldLabel, field]) => (
          <Flex key={field} gap={8} alignItems="center">
            <span style={{ width: 140, fontSize: 14, color: "#6b7280" }}>{fieldLabel}</span>
            <span
              style={{
                flex: 1,
                fontSize: 14,
                fontFamily: "monospace",
                fontWeight: 500,
                color: "#374151",
              }}
            >
              {value[field]}
            </span>
          </Flex>
        ))}
      </Flex>
    </div>
  );
}

function GroupList({
  ids,
  nameMap,
  emptyText,
}: {
  ids: (string | number)[];
  nameMap: Map<string, string>;
  emptyText: string;
}) {
  if (ids.length === 0) {
    return <span style={{ fontSize: 13, color: "#9ca3af", fontStyle: "italic" }}>{emptyText}</span>;
  }

  return (
    <Flex gap={6} direction="column">
      {ids.map((id) => {
        const key = String(id);
        const name = nameMap.get(key);
        return (
          <Flex key={key} gap={6} alignItems="center">
            <span style={{ fontSize: 13, fontWeight: 500, color: "#374151" }}>{name ?? key}</span>
            {name && (
              <Tooltip>
                <TooltipTrigger asChild>
                  <button
                    type="button"
                    style={{
                      display: "inline-flex",
                      alignItems: "center",
                      justifyContent: "center",
                      width: 14,
                      height: 14,
                      borderRadius: "50%",
                      border: "1px solid #d1d5db",
                      background: "transparent",
                      cursor: "default",
                      fontSize: 9,
                      fontWeight: 700,
                      color: "#9ca3af",
                      lineHeight: 1,
                      flexShrink: 0,
                    }}
                  >
                    i
                  </button>
                </TooltipTrigger>
                <TooltipContent side="right">ID: {key}</TooltipContent>
              </Tooltip>
            )}
          </Flex>
        );
      })}
    </Flex>
  );
}

// ---------------------------------------------------------------------------
// Tag-input component (for editable group lists)
// ---------------------------------------------------------------------------

function TagInput({
  values,
  onChange,
  placeholder,
}: {
  values: string[];
  onChange: (next: string[]) => void;
  placeholder: string;
}) {
  const [input, setInput] = useState("");
  const inputRef = useRef<HTMLInputElement>(null);

  const addTag = (raw: string) => {
    const tag = raw.trim();
    if (!tag || values.includes(tag)) return;
    onChange([...values, tag]);
    setInput("");
  };

  const removeTag = (tag: string) => onChange(values.filter((v) => v !== tag));

  return (
    <div
      style={{
        border: "1px solid #d1d5db",
        borderRadius: 6,
        padding: "6px 8px",
        display: "flex",
        flexWrap: "wrap",
        gap: 6,
        cursor: "text",
        background: "white",
        minHeight: 36,
      }}
      onClick={() => inputRef.current?.focus()}
      onKeyDown={(e) => {
        if (e.key === "Enter" || e.key === " ") {
          e.preventDefault();
          inputRef.current?.focus();
        }
      }}
    >
      {values.map((v) => (
        <span
          key={v}
          style={{
            display: "inline-flex",
            alignItems: "center",
            gap: 4,
            background: "#f3f4f6",
            border: "1px solid #e5e7eb",
            borderRadius: 4,
            padding: "2px 8px",
            fontSize: 13,
            fontWeight: 500,
            color: "#374151",
          }}
        >
          {v}
          <Tooltip>
            <TooltipTrigger asChild>
              <button
                type="button"
                onClick={(e) => {
                  e.stopPropagation();
                  removeTag(v);
                }}
                style={{
                  background: "none",
                  border: "none",
                  cursor: "pointer",
                  color: "#9ca3af",
                  padding: 0,
                  lineHeight: 1,
                  fontSize: 14,
                }}
                aria-label={`Remove ${v}`}
              >
                ×
              </button>
            </TooltipTrigger>
            <TooltipContent>Remove</TooltipContent>
          </Tooltip>
        </span>
      ))}
      <input
        ref={inputRef}
        value={input}
        onChange={(e) => setInput(e.target.value)}
        onKeyDown={(e) => {
          if (e.key === "Enter" || e.key === ",") {
            e.preventDefault();
            addTag(input);
          }
          if (e.key === "Backspace" && !input && values.length > 0)
            removeTag(values[values.length - 1]);
        }}
        onBlur={() => {
          if (input.trim()) addTag(input);
        }}
        placeholder={values.length === 0 ? placeholder : ""}
        style={{
          border: "none",
          outline: "none",
          fontSize: 13,
          minWidth: 120,
          flex: 1,
          background: "transparent",
          color: "#374151",
        }}
      />
    </div>
  );
}

// ---------------------------------------------------------------------------
// Access Control section
// ---------------------------------------------------------------------------

function AccessControlDisplay({ vm }: { vm: ReturnType<typeof useSettingsViewModel> }) {
  const {
    accessControl,
    groupNameMap,
    role,
    canAdminister,
    acDraft,
    setAcDraft,
    acSaving,
    acSaveStatus,
    acEditing,
    startAcEdit,
    cancelAcEdit,
    handleSaveAccessControl,
  } = vm;

  // Editable state (superusers only) — draft managed by view-model

  const cancelEdit = cancelAcEdit;

  const handleSave = handleSaveAccessControl;

  const roleLabels: Record<string, string> = {
    viewer: "Viewer",
    editor: "Editor",
    superuser: "Superuser",
  };

  const roleDescriptions: Record<string, string> = {
    viewer: "Read-only access to public/shared blueprints",
    editor: "Can create, edit, and delete own blueprints",
    superuser: "All editor rights plus admin actions",
  };

  return (
    <div>
      <Flex alignItems="center" justifyContent="space-between" style={{ marginBottom: 12 }}>
        <h3 style={{ margin: 0, fontSize: 16, fontWeight: 600 }}>Access Control</h3>
        {canAdminister && !acEditing && (
          <button
            type="button"
            onClick={startAcEdit}
            style={{
              fontSize: 13,
              color: "#2563eb",
              background: "none",
              border: "none",
              cursor: "pointer",
              padding: 0,
            }}
          >
            Edit
          </button>
        )}
      </Flex>

      {/* Your role */}
      <Flex gap={8} alignItems="center" style={{ marginBottom: 16 }}>
        <span style={{ width: 140, fontSize: 14, color: "#6b7280" }}>Your Role</span>
        <Flex gap={6} alignItems="center">
          <span
            style={{ fontSize: 14, fontWeight: 600, color: "#374151", textTransform: "capitalize" }}
          >
            {roleLabels[role]}
          </span>
          <Tooltip>
            <TooltipTrigger asChild>
              <button
                type="button"
                style={{
                  display: "inline-flex",
                  alignItems: "center",
                  justifyContent: "center",
                  width: 16,
                  height: 16,
                  borderRadius: "50%",
                  border: "1px solid #d1d5db",
                  background: "transparent",
                  cursor: "default",
                  fontSize: 10,
                  fontWeight: 700,
                  color: "#9ca3af",
                  lineHeight: 1,
                  flexShrink: 0,
                }}
              >
                i
              </button>
            </TooltipTrigger>
            <TooltipContent side="right">{roleDescriptions[role]}</TooltipContent>
          </Tooltip>
        </Flex>
      </Flex>

      <Flex gap={16} direction="column">
        {/* Superuser groups */}
        <div>
          <span style={{ display: "block", fontSize: 13, color: "#6b7280", marginBottom: 6 }}>
            Superuser Groups
          </span>
          {acEditing ? (
            <TagInput
              values={acDraft!.superuserGroupIds}
              onChange={(next) => setAcDraft({ ...acDraft!, superuserGroupIds: next })}
              placeholder="Add group name and press Enter…"
            />
          ) : (
            <GroupList
              ids={accessControl.superuserGroupIds}
              nameMap={groupNameMap}
              emptyText="None configured"
            />
          )}
        </div>

        {/* Editor groups */}
        <div>
          <span style={{ display: "block", fontSize: 13, color: "#6b7280", marginBottom: 6 }}>
            Editor Groups
          </span>
          {acEditing ? (
            <TagInput
              values={acDraft!.editorGroupIds}
              onChange={(next) => setAcDraft({ ...acDraft!, editorGroupIds: next })}
              placeholder="Add group name and press Enter…"
            />
          ) : (
            <GroupList
              ids={accessControl.editorGroupIds}
              nameMap={groupNameMap}
              emptyText="None configured"
            />
          )}
        </div>
      </Flex>

      {/* Edit action bar */}
      {acEditing && (
        <Flex gap={8} alignItems="center" style={{ marginTop: 16 }}>
          <Button type="primary" onClick={handleSave} loading={acSaving} busyLabel="Saving…">
            Save
          </Button>
          <Button type="ghost" onClick={cancelEdit} disabled={acSaving}>
            Cancel
          </Button>
          {acSaveStatus === "error" && (
            <span style={{ fontSize: 13, color: "#dc2626" }}>Save failed — check console</span>
          )}
        </Flex>
      )}
      {acSaveStatus === "saved" && !acEditing && (
        <p style={{ fontSize: 13, color: "#16a34a", marginTop: 8 }}>✓ Saved successfully</p>
      )}

      {!acEditing && canAdminister && (
        <p style={{ fontSize: 12, color: "#9ca3af", marginTop: 12, fontStyle: "italic" }}>
          Enter CDF group names (e.g. <code>blueprint-editors</code>). Changes take effect on next
          login.
        </p>
      )}
    </div>
  );
}

// ---------------------------------------------------------------------------
// Data Model Settings section (view triplets only)
// ---------------------------------------------------------------------------

const RESOURCE_KEYS = ["Asset", "Time Series", "File"] as const;

function DataModelSettingsDisplay({ vm }: { vm: ReturnType<typeof useSettingsViewModel> }) {
  const { config } = vm;

  return (
    <div>
      <h3 style={{ margin: 0, fontSize: 16, fontWeight: 600, marginBottom: 12 }}>
        Data Model Settings
      </h3>

      <p style={{ margin: "0 0 16px", fontSize: 12, color: "#6b7280", lineHeight: 1.45 }}>
        Asset, Time Series, and File view mappings are managed via deployment configuration (
        <code>app.json</code> / app bundle), not editable here.
      </p>

      {RESOURCE_KEYS.map((key, index) => {
        const value = config[key] ?? APP_SETTINGS_DEFAULTS[key]!;
        return (
          <div key={key}>
            {index > 0 ? <Divider style={{ margin: "12px 0" }} /> : null}
            <ViewConfigDisplay label={key} value={value} />
          </div>
        );
      })}
    </div>
  );
}

// ---------------------------------------------------------------------------
// Page
// ---------------------------------------------------------------------------

export function Settings() {
  const vm = useSettingsViewModel();
  const { isLoading } = useAppConfig();

  if (isLoading) {
    return (
      <div style={{ padding: 32 }}>
        <p style={{ color: "#6b7280" }}>Loading settings...</p>
      </div>
    );
  }

  return (
    <div style={{ maxWidth: 960, margin: "0 auto", padding: "32px 24px" }}>
      <h2 className="text-2xl font-bold mb-2">Application Settings</h2>
      <p style={{ marginBottom: 32, color: "#6b7280", fontSize: 14 }}>
        Configuration settings for this application. Superusers can edit access control. Data model
        view mappings are read-only reference from the deployment bundle. Access control changes
        take effect on next login.
      </p>

      <div
        style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 48, alignItems: "start" }}
      >
        <div style={{ display: "flex", flexDirection: "column", gap: 32 }}>
          <AccessControlDisplay vm={vm} />
        </div>
        <DataModelSettingsDisplay vm={vm} />
      </div>
    </div>
  );
}
