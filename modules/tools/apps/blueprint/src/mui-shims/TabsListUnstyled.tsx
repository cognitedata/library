// Stub for @mui/base/TabsListUnstyled
// This is a compatibility shim for @cognite/cogs.js
import React from "react";

const TabsListUnstyled = React.forwardRef<HTMLDivElement, any>((props, ref) => {
  const { children, ...other } = props;
  return (
    <div ref={ref} role="tablist" {...other}>
      {children}
    </div>
  );
});

TabsListUnstyled.displayName = "TabsListUnstyled";

export default TabsListUnstyled;
