import type { BlueprintComment } from "@/Blueprint/typings";
import { Button } from "@cognite/cogs.js";
import type { ReactNode } from "react";
import { AuthorLine } from "./AuthorLine";

export type CommentThreadProps = {
  roots: BlueprintComment[];
  repliesByParent: Map<string, BlueprintComment[]>;
  profileMap?: Map<string, string>;
  onReply: (rootExternalId: string) => void;
  onResolve: (commentExternalId: string) => void;
  renderBody: (text: string, className?: string) => ReactNode;
};

export function CommentThread({
  roots,
  repliesByParent,
  profileMap,
  onReply,
  onResolve,
  renderBody,
}: CommentThreadProps) {
  return (
    <>
      {roots.map((root) => (
        <div
          key={root.externalId}
          className={`rounded-lg border border-gray-200 px-3 py-2.5 ${
            root.resolved ? "bg-gray-50 opacity-75" : "bg-white opacity-100"
          }`}
        >
          <AuthorLine
            authorEmail={root.authorEmail}
            createdAt={root.createdAt}
            profileMap={profileMap}
          />
          {renderBody(root.text)}
          <div className="flex flex-wrap gap-2">
            <Button type="ghost" size="small" onClick={() => onReply(root.externalId)}>
              Reply
            </Button>
            {!root.resolved && (
              <Button type="ghost" size="small" onClick={() => onResolve(root.externalId)}>
                Resolve
              </Button>
            )}
          </div>
          {(repliesByParent.get(root.externalId) ?? []).slice(0, 50).map((r) => (
            <div key={r.externalId} className="mt-2.5 ml-3 border-l-2 border-gray-200 pl-3">
              <AuthorLine
                authorEmail={r.authorEmail}
                createdAt={r.createdAt}
                profileMap={profileMap}
                nameClassName="text-gray-600"
              />
              {renderBody(r.text, "my-1.5")}
              <Button type="ghost" size="small" onClick={() => onReply(root.externalId)}>
                Reply
              </Button>
            </div>
          ))}
        </div>
      ))}
    </>
  );
}
