import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";
import { createHostClient } from "@client@";
import { readLocalCredentialForTarget } from "@control@";

const desired = readFileSync("@promptFile@", "utf8").trim();
const target = "127.0.0.1:@port@";
const credential = readLocalCredentialForTarget(join(homedir(), ".paseo"), target);
if (!credential) throw new Error("The local daemon has no matching instance credential");

const client = createHostClient(target, {
  clientId: randomUUID(),
  clientType: "cli",
  appVersion: "@version@",
  localCredential: () => credential,
  reconnect: { enabled: false },
});

try {
  await client.connect();
  const current = (await client.getDaemonConfig()).config.appendSystemPrompt ?? "";
  if (current.trim() !== desired) {
    await client.patchDaemonConfig({ appendSystemPrompt: desired });
  }
} finally {
  await client.close();
}
