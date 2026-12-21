import { resolveProfileDisplayName } from "@/contexts/ProfilesContext";

export type AuthorLineProps = {
  authorEmail: string;
  createdAt?: string | number | Date;
  profileMap?: Map<string, string>;
  nameClassName?: string;
  className?: string;
};

export function AuthorLine({
  authorEmail,
  createdAt,
  profileMap,
  nameClassName = "text-gray-700",
  className = "",
}: AuthorLineProps) {
  const displayName = resolveProfileDisplayName(authorEmail, profileMap);
  if (createdAt === undefined) {
    return (
      <div className={`text-xs font-medium ${nameClassName} ${className}`} title={authorEmail}>
        {displayName}
      </div>
    );
  }
  return (
    <div className={`flex justify-between gap-2 ${className}`}>
      <span className={`truncate text-xs font-medium ${nameClassName}`} title={authorEmail}>
        {displayName}
      </span>
      <span className="shrink-0 text-[11px] text-gray-400">
        {new Date(createdAt).toLocaleString()}
      </span>
    </div>
  );
}
