import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";
import { isDeepStrictEqual } from "node:util";
import { createHostClient } from "@client@";
import { readLocalCredentialForTarget } from "@control@";

const desired = JSON.parse(readFileSync("@manifest@", "utf8"));
const [operation, provider, ...extra] = process.argv.slice(2);
if (extra.length || !(operation === "apply" && !provider || operation === "check" && Object.hasOwn(desired, provider))) {
  throw new Error("Expected apply or check <kitchen provider>");
}
const target = "127.0.0.1:@port@";
const credential = readLocalCredentialForTarget(join(homedir(), ".paseo"), target);
if (!credential) throw new Error("The local daemon has no matching instance credential");
const client = createHostClient(target, {
  clientId: randomUUID(), clientType: "cli", appVersion: "@version@",
  localCredential: () => credential,
  reconnect: { enabled: false },
});

try {
  await client.connect();
  const current = (await client.getDaemonConfig()).config.providers ?? {};
  let persisted;
  try {
    persisted = JSON.parse(readFileSync(join(homedir(), ".paseo", "config.json"), "utf8")).agents?.providers ?? {};
  } catch (error) {
    if (error.code !== "ENOENT") throw error;
    persisted = {};
  }
  const updates = {};
  for (const [id, spec] of Object.entries(desired)) {
    if (!isDeepStrictEqual(current[id], persisted[id]) && !isDeepStrictEqual(persisted[id], spec)) {
      throw new Error(`Review pending settings on ${id} before registering it`);
    }
    if (!isDeepStrictEqual(current[id], spec)) updates[id] = spec;
  }
  const changed = Object.keys(updates).length > 0;
  if (operation === "apply" && changed) {
    // The daemon merges provider records. Refuse unmanaged options, nested
    // permission rules or environment entries that would survive the patch and
    // change what the alias launches. A record without a command launches the
    // bare CLI; the reviewed command may replace that, but never a command
    // someone else set.
    const isPlainObject = value => value !== null && typeof value === "object" && !Array.isArray(value);
    const hasUnmanagedKey = (existing, spec) => {
      if (!isPlainObject(existing)) return false;
      const target = isPlainObject(spec) ? spec : {};
      for (const key of Object.keys(existing)) {
        if (!Object.hasOwn(target, key)) return true;
        if (hasUnmanagedKey(existing[key], target[key])) return true;
      }
      return false;
    };
    for (const [id, spec] of Object.entries(updates)) {
      const existing = current[id];
      if (!existing) continue;
      if (existing.extends !== spec.extends ||
          (existing.command !== undefined && !isDeepStrictEqual(existing.command, spec.command)) ||
          hasUnmanagedKey(existing, spec)) {
        throw new Error(`Review conflicting settings on ${id} before registering it`);
      }
    }
    await client.patchDaemonConfig({ providers: updates });
  }
  const effective = operation === "apply" && changed ? (await client.getDaemonConfig()).config.providers : current;
  for (const [id, spec] of Object.entries(desired)) {
    if (!isDeepStrictEqual(effective?.[id], spec)) {
      throw new Error(`The daemon did not retain the reviewed settings for ${id}`);
    }
  }
  if (operation === "check" && !desired[provider].enabled) {
    throw new Error(`No dedicated subscription is enabled for ${provider}`);
  }
} finally {
  await client.close();
}
