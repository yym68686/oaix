import type { TokenModelAccessSettings } from "@/lib/api";

export const DEFAULT_TEST_MODEL = "gpt-5.6-luna";

export const TEST_MODEL_OPTIONS = [
  "gpt-5.5",
  "gpt-5.6-sol",
  "gpt-5.6-terra",
  "gpt-5.6-luna",
  "gpt-6-astra",
  "gpt-6-sol",
  "gpt-6-luna",
] as const;

export type TestModel = string;

export const USER_TOKEN_PROBE_MODEL_SETTING_KEY = "token_probe_model";
export const ADMIN_TOKEN_PROBE_MODEL_SETTING_KEY = "admin_token_probe_model";

function isTextModel(model: string): boolean {
  return /^[a-z0-9][a-z0-9._:-]{0,127}$/.test(model) && !model.startsWith("gpt-image-");
}

export function testModelOptions(settings: TokenModelAccessSettings | null, selected: string) {
  const known = settings?.plans.filter((plan) => plan.capability_known) ?? [];
  const models = known.length ? known.flatMap((plan) => plan.models ?? []) : TEST_MODEL_OPTIONS;
  return Array.from(new Set([...models.filter(isTextModel), selected]), (model) => ({
    label: model,
    value: model,
  }));
}

export function normalizeTestModel(value: unknown): TestModel {
  const raw = typeof value === "string" ? value.trim().toLowerCase() : "";
  return isTextModel(raw) ? raw : DEFAULT_TEST_MODEL;
}

export function testModelSettingPayload(model: TestModel): { model: TestModel } {
  return { model: normalizeTestModel(model) };
}

export function testModelFromSettingValue(value: unknown): TestModel {
  if (typeof value === "string") {
    return normalizeTestModel(value);
  }
  if (value && typeof value === "object" && "model" in value) {
    return normalizeTestModel((value as { model?: unknown }).model);
  }
  return DEFAULT_TEST_MODEL;
}

export function testModelFromSettings(items: Array<{ key: string; value: unknown }>, key: string): TestModel {
  const item = items.find((candidate) => candidate.key === key);
  return item ? testModelFromSettingValue(item.value) : DEFAULT_TEST_MODEL;
}
