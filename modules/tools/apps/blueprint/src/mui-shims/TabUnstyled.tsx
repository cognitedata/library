// Stub for @mui/base/TabUnstyled
// This is a compatibility shim for @cognite/cogs.js
import React from "react";
import { TabsContext } from "./TabsUnstyled";

const TabUnstyled = React.forwardRef<HTMLButtonElement, any>((props, ref) => {
  const { children, value, onChange, ...other } = props;
  const tabsContext = React.useContext(TabsContext);

  const handleClick = () => {
    if (tabsContext.onChange) {
      tabsContext.onChange(value);
    }
    if (onChange) {
      onChange({}, value);
    }
  };

  const selected = tabsContext.value === value;

  return (
    <button ref={ref} role="tab" aria-selected={selected} onClick={handleClick} {...other}>
      {children}
    </button>
  );
});

TabUnstyled.displayName = "TabUnstyled";

export default TabUnstyled;
