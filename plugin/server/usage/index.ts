// Registers Order Up's bundled hardened Paseo usage sources (`maple` and
// `openrouter-key`) when running on Paseo >= 0.19.1 (`registerUsageSource`
// available) while avoiding duplicate-ID collisions during the NixOS cutover
// off standalone `/etc/paseo-plugins/{maple-usage,openrouter-key-usage}` plugins.

import { existsSync } from "node:fs";
import { createMapleUsageSource, type MapleUsageSourceOptions } from "./maple";
import { createOpenRouterUsageSource, type OpenRouterUsageSourceOptions } from "./openrouter";
import type { UsageCapableServer } from "./shared";

export const LEGACY_MAPLE_PLUGIN_MANIFEST = "/etc/paseo-plugins/maple-usage/paseo-plugin.json";
export const LEGACY_OPENROUTER_PLUGIN_MANIFEST =
  "/etc/paseo-plugins/openrouter-key-usage/paseo-plugin.json";

export interface BundledUsageOptions {
  env?: NodeJS.ProcessEnv;
  fileExists?: (path: string) => boolean;
  maple?: MapleUsageSourceOptions;
  openRouter?: OpenRouterUsageSourceOptions;
}

export function registerBundledUsageSources(
  server: UsageCapableServer,
  options: BundledUsageOptions = {},
): { registered: string[] } {
  const registered: string[] = [];
  if (typeof server.registerUsageSource !== "function") {
    return { registered };
  }

  const env = options.env ?? process.env;
  const override = env.ORDER_UP_BUNDLED_USAGE?.trim();
  if (override === "0" || override === "false") {
    return { registered };
  }

  const force = override === "1" || override === "true";
  const fileExists = options.fileExists ?? existsSync;

  const legacyMaplePresent = !force && fileExists(LEGACY_MAPLE_PLUGIN_MANIFEST);
  if (!legacyMaplePresent) {
    server.registerUsageSource(createMapleUsageSource({ env, ...options.maple }));
    registered.push("maple");
  }

  const legacyOpenRouterPresent = !force && fileExists(LEGACY_OPENROUTER_PLUGIN_MANIFEST);
  if (!legacyOpenRouterPresent) {
    server.registerUsageSource(createOpenRouterUsageSource({ env, ...options.openRouter }));
    registered.push("openrouter-key");
  }

  return { registered };
}
