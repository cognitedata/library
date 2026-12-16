import type { IconType } from "@cognite/cogs.js";
import { Flex, Icon } from "@cognite/cogs.js";

type EmptyStateProps = {
  visible: boolean;
  message: string;
  icon: IconType;
};

export const EmptyState = ({ visible, message, icon }: EmptyStateProps) => {
  if (!visible) return null;
  return (
    <Flex
      direction="column"
      gap={8}
      alignItems="center"
      justifyContent="center"
      className="w-full text-center"
      style={{ color: "var(--cogs-text-icon--muted)", margin: "8px 0" }}
    >
      <Icon type={icon} />
      <div className="px-4">{message}</div>
    </Flex>
  );
};
