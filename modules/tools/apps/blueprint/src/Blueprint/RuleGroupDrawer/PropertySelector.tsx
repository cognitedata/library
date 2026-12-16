import { useRelationPropertiesQuery } from "@/Blueprint/hooks/useQuery/useRelationPropertiesQuery";
import { resolveFilterPropertyOption } from "@/Blueprint/utils/relation-rule-parse";
import {
  isRuleConfigurableRelationCategory,
  isRuleSelectableViewProperty,
} from "@/Blueprint/utils/view-property-category";
import { Input, Select } from "@cognite/cogs.js";
import type React from "react";
import { useEffect, useMemo } from "react";
import styled from "styled-components";

import { propertySelectStyles } from "./property-select-styles";

/** Portal + fixed positioning so the menu opens below inside scrollable rule drawers. */
const propertySelectMenuProps = {
  menuPlacement: "bottom" as const,
  menuPortalTarget: document.body,
  menuPosition: "fixed" as const,
};

const PropertySelectShell = styled.div`
  width: 100%;
  min-width: 0;
  max-width: 100%;

  .cogs-select {
    max-width: 100%;
  }
`;

interface PropertySelectorProps {
  space: string;
  view: string;
  version: string;
  value: string;
  onChange: (value: string) => void;
  placeholder?: string;
  /** Associates manual-entry inputs with an external label */
  inputId?: string;
  /** Accessible name for select-based property pickers */
  ariaLabel?: string;
  /** Prepended to the dropdown (e.g. virtual time series options). */
  extraOptions?: Array<{ value: string; label: string }>;
}

export const PropertySelector: React.FC<PropertySelectorProps> = ({
  space,
  view,
  version,
  value,
  onChange,
  placeholder = "Property (variable name)",
  inputId,
  ariaLabel = "Property",
  extraOptions,
}) => {
  const {
    data: availableProperties,
    isLoading,
    error,
  } = useRelationPropertiesQuery(space, view, version);

  const extra = extraOptions ?? [];

  const selectableProperties = useMemo(
    () => (availableProperties ?? []).filter((p) => isRuleSelectableViewProperty(p.category)),
    [availableProperties]
  );

  const baseOptions = useMemo(() => {
    const fromView = selectableProperties.map((prop) => {
      const isRelation = isRuleConfigurableRelationCategory(prop.category);
      const displayName = prop.dmDisplayName ?? prop.identifier;
      return {
        value: prop.identifier,
        label: isRelation ? `→ ${displayName}` : displayName,
      };
    });
    return [...extra.map((o) => ({ value: o.value, label: o.label })), ...fromView];
  }, [extra, selectableProperties]);

  const resolvedValue = useMemo(
    () => resolveFilterPropertyOption(value, baseOptions) ?? value,
    [value, baseOptions]
  );

  const options = useMemo(() => {
    if (!resolvedValue || baseOptions.some((o) => o.value === resolvedValue)) {
      return baseOptions;
    }
    return [{ value: resolvedValue, label: resolvedValue }, ...baseOptions];
  }, [baseOptions, resolvedValue]);

  useEffect(() => {
    if (!space || !view || !version || isLoading || error) return;
    if (!value) return;
    const canonical = resolveFilterPropertyOption(value, baseOptions);
    if (canonical && canonical !== value) {
      onChange(canonical);
    }
  }, [value, baseOptions, onChange, space, view, version, isLoading, error]);

  if (!space || !view || !version) {
    return (
      <Input
        id={inputId}
        aria-label={ariaLabel}
        value={value}
        onChange={(e) => onChange(e.target.value)}
        placeholder={placeholder}
      />
    );
  }

  if (isLoading) {
    return (
      <Input
        id={inputId}
        aria-label={ariaLabel}
        value={value}
        onChange={(e) => onChange(e.target.value)}
        placeholder="Loading properties..."
        disabled
      />
    );
  }

  if (error) {
    return (
      <Input
        id={inputId}
        aria-label={ariaLabel}
        value={value}
        onChange={(e) => onChange(e.target.value)}
        placeholder="Error loading properties - type manually"
      />
    );
  }

  if (!selectableProperties.length) {
    if (extra.length > 0) {
      const onlyExtra = extra.map((o) => ({ value: o.value, label: o.label }));
      const selected =
        onlyExtra.find((o) => o.value === resolvedValue) ??
        (resolvedValue ? { value: resolvedValue, label: resolvedValue } : undefined);
      const onlyExtraWithSaved =
        resolvedValue && !onlyExtra.some((o) => o.value === resolvedValue)
          ? [{ value: resolvedValue, label: resolvedValue }, ...onlyExtra]
          : onlyExtra;
      return (
        <PropertySelectShell>
          <Select<string>
            inputId={inputId}
            aria-label={ariaLabel}
            value={selected}
            options={onlyExtraWithSaved}
            onChange={(option: { value: string; label: string } | null) =>
              onChange(option?.value || "")
            }
            placeholder={placeholder}
            styles={propertySelectStyles}
            {...propertySelectMenuProps}
          />
        </PropertySelectShell>
      );
    }
    return (
      <Input
        id={inputId}
        aria-label={ariaLabel}
        value={value}
        onChange={(e) => onChange(e.target.value)}
        placeholder="No properties found - type manually"
      />
    );
  }

  const selectedOption = options.find((opt) => opt.value === resolvedValue) ?? undefined;

  return (
    <PropertySelectShell>
      <Select<string>
        inputId={inputId}
        aria-label={ariaLabel}
        value={selectedOption}
        options={options}
        onChange={(option: { value: string; label: string } | null) =>
          onChange(option?.value || "")
        }
        placeholder={placeholder}
        styles={propertySelectStyles}
        {...propertySelectMenuProps}
      />
    </PropertySelectShell>
  );
};
