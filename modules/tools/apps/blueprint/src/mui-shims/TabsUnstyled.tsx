// Stub for @mui/base/TabsUnstyled
// This is a compatibility shim for @cognite/cogs.js
import type { ComponentPropsWithoutRef, SyntheticEvent } from "react";
import { createContext, forwardRef, useCallback, useEffect, useMemo, useState } from "react";

type TabsUnstyledProps = ComponentPropsWithoutRef<"div"> & {
  value?: number | string;
  defaultValue?: number | string;
  onChange?: (event: SyntheticEvent, value: number | string) => void;
  children?: React.ReactNode;
};

type TabsContextValue = {
  value: number | string;
  onChange: (newValue: number | string) => void;
};

const TabsUnstyled = forwardRef<HTMLDivElement, TabsUnstyledProps>((props, ref) => {
  const { children, value, onChange, defaultValue, ...other } = props;
  const [selectedValue, setSelectedValue] = useState(value ?? defaultValue ?? 0);

  const handleChange = useCallback(
    (newValue: number | string) => {
      setSelectedValue(newValue);
      if (onChange) {
        const syntheticEvent = {} as SyntheticEvent;
        onChange(syntheticEvent, newValue);
      }
    },
    [onChange]
  );

  useEffect(() => {
    if (value !== undefined) {
      setSelectedValue(value);
    }
  }, [value]);

  const context = useMemo(
    (): TabsContextValue => ({
      value: selectedValue,
      onChange: handleChange,
    }),
    [selectedValue, handleChange]
  );

  return (
    <TabsContext.Provider value={context}>
      <div ref={ref} {...other}>
        {children}
      </div>
    </TabsContext.Provider>
  );
});

TabsUnstyled.displayName = "TabsUnstyled";

export const TabsContext = createContext<TabsContextValue>({ value: 0, onChange: () => {} });

export default TabsUnstyled;
