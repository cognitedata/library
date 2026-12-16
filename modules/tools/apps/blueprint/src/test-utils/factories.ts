import { type AppSettings, getAppSettingsFromNode } from "@/Blueprint/service/app-settings.service";
import type {
  BlueprintComment,
  BlueprintDefinition,
  BlueprintReference,
  Rule,
  RuleGroup,
  RuleOutput,
  User,
} from "@/Blueprint/typings";
import type { OrnateShapeObject } from "@/ornate";

const defaultUser: User = {
  uid: "test-user",
  email: "test@example.com",
  cdfUserExternalId: "test@example.com",
  role: "viewer",
};

export function makeUser(overrides: Partial<User> = {}): User {
  return { ...defaultUser, ...overrides };
}

export function makeAppSettings(overrides: Partial<AppSettings> = {}): AppSettings {
  return { ...getAppSettingsFromNode(), ...overrides } as AppSettings;
}

export function makeRuleOutput(overrides: Partial<RuleOutput> = {}): RuleOutput {
  return { ...overrides };
}

export function makeRule(overrides: Partial<Rule<RuleOutput>> = {}): Rule<RuleOutput> {
  return {
    id: "rule-1",
    type: "single",
    expression: "true",
    output: makeRuleOutput(),
    ...overrides,
  };
}

export function makeRuleGroup(overrides: Partial<RuleGroup> = {}): RuleGroup {
  return {
    id: "rule-group-1",
    name: "Test rule group",
    rules: [makeRule()],
    ...overrides,
  };
}

export function makeCanvasShape(overrides: Partial<OrnateShapeObject> = {}): OrnateShapeObject {
  const base: OrnateShapeObject = {
    className: "Rect",
    attrs: {
      id: "shape-1",
      x: 0,
      y: 0,
      width: 100,
      height: 40,
    },
    children: [],
  };
  return {
    ...base,
    ...overrides,
    attrs: { ...base.attrs, ...overrides.attrs },
    children: overrides.children ?? base.children,
  };
}

export function makeBlueprintReference(
  overrides: Partial<BlueprintReference> = {}
): BlueprintReference {
  const createdBy = overrides.createdBy ?? makeUser();
  return {
    externalId: "bp-external-1",
    name: "Test blueprint",
    lastOpened: Date.now(),
    ...overrides,
    createdBy,
  };
}

export function makeBlueprintComment(overrides: Partial<BlueprintComment> = {}): BlueprintComment {
  return {
    externalId: "comment-1",
    blueprintExternalId: "bp-external-1",
    shapeId: "shape-1",
    parentCommentExternalId: null,
    text: "Test comment",
    authorEmail: "test@example.com",
    createdAt: "2026-01-01T00:00:00Z",
    mentionedEmails: [],
    resolved: false,
    ...overrides,
  };
}

export function makeBlueprintDefinition(
  overrides: Partial<BlueprintDefinition> = {}
): BlueprintDefinition {
  const createdBy = overrides.createdBy ?? makeUser();
  return {
    externalId: "bp-external-1",
    name: "Test blueprint",
    lastOpened: Date.now(),
    nonPDFFiles: [],
    ornateShapes: [],
    timeSeriesTags: [],
    ...overrides,
    createdBy,
  };
}
