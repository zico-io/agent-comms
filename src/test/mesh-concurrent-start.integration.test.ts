/**
 * Concurrent-startup regression test for MeshStore.
 *
 * Reproduces the islanding bug: when several peers start at the SAME time with
 * no coordinator yet, they race to bind the coordinator port. Exactly one wins
 * becomeCoordinator; the losers used to get EADDRINUSE and degrade to isolated
 * islands (seeing only themselves) instead of joining the winner. This left
 * co-located agents unable to see each other.
 *
 * Unlike mesh-smoke, this test does NOT gate startup on the coordinator port
 * being bound first — every peer is launched at once so the race actually
 * happens. With the fix (bounded connect→become retry) all peers converge on
 * one mesh and each sees every other.
 *
 * Run: node dist/test/mesh-concurrent-start.integration.test.js
 */

import * as assert from "node:assert/strict";
import * as child_process from "node:child_process";

const RACE_PORT = 19879;
const PEER_COUNT = 5;

interface TestMessage {
  type: string;
  data: Record<string, number | string | boolean>;
}

interface PeerHandle {
  name: string;
  messages: TestMessage[];
  exit: Promise<void>;
}

function isTestMessage(value: unknown): value is TestMessage {
  return (
    typeof value === "object" &&
    value !== null &&
    "type" in value &&
    typeof (value as { type: unknown }).type === "string"
  );
}

/** Peer script: init the mesh, register, let it settle, report agents seen. */
function buildScript(name: string): string {
  return [
    `const { MeshStore } = require("./dist/core/mesh-store.js");`,
    `function log(msg) { process.stdout.write(JSON.stringify(msg) + "\\n"); }`,
    `(async () => {`,
    `  const store = new MeshStore(${String(RACE_PORT)});`,
    `  await store.init();`,
    `  const agent = await store.registerAgent({`,
    `    name: "${name}", harness: "race",`,
    `    cwd: "/test/${name}", pid: process.pid,`,
    `    visibility: "visible", tags: [],`,
    `  });`,
    `  const role = store.transport.isCoordinator ? "coordinator" : (store.connected ? "client" : "island");`,
    `  log({ type: "registered", data: { id: agent.id, role } });`,
    // Give presence time to propagate, including one coordinator resync tick.
    `  await new Promise(r => setTimeout(r, 8000));`,
    `  const agents = await store.listAgents(agent.id);`,
    `  log({ type: "agents", data: { count: agents.length, role } });`,
    `  await store.shutdown();`,
    `  process.exit(0);`,
    `})().catch(e => { console.error(e); process.exit(1); });`,
  ].join("\n");
}

function spawnPeer(name: string): PeerHandle {
  const messages: TestMessage[] = [];
  const child = child_process.spawn("node", ["-e", buildScript(name)], {
    stdio: ["pipe", "pipe", "pipe"],
  });

  let buffer = "";
  child.stdout.on("data", (data: Buffer) => {
    buffer += data.toString();
    const lines = buffer.split("\n");
    buffer = lines.pop() ?? "";
    for (const line of lines) {
      if (line.trim().length === 0) continue;
      try {
        const parsed: unknown = JSON.parse(line);
        if (isTestMessage(parsed)) messages.push(parsed);
      } catch {
        /* skip non-JSON lines */
      }
    }
  });

  const exit = new Promise<void>((resolve, reject) => {
    let stderr = "";
    child.stderr.on("data", (data: Buffer) => {
      stderr += data.toString();
    });
    child.on("error", reject);
    child.on("exit", (code) => {
      if (code === 0) resolve();
      else
        reject(
          new Error(`${name} exited with code ${String(code)}:\n${stderr}`),
        );
    });
  });

  return { name, messages, exit };
}

async function main(): Promise<void> {
  console.log(
    `=== Concurrent-start test: ${String(PEER_COUNT)} peers racing for port ${String(RACE_PORT)} ===\n`,
  );

  // Launch every peer at once — no port-wait gate — so they race.
  const peers = Array.from({ length: PEER_COUNT }, (_unused, i) =>
    spawnPeer(`peer-${String(i)}`),
  );

  await Promise.all(peers.map((p) => p.exit));

  const counts = peers.map((p) => {
    const msg = p.messages.find((m) => m.type === "agents");
    const count =
      msg && typeof msg.data.count === "number" ? msg.data.count : 0;
    const role = msg && typeof msg.data.role === "string" ? msg.data.role : "?";
    console.log(`  ${p.name}: sees ${String(count)} agent(s) [${role}]`);
    return count;
  });

  // Every peer must have registered and must see the whole fleet. A peer that
  // islanded would see only itself (1), which is the bug this guards against.
  for (const p of peers) {
    assert.ok(
      p.messages.find((m) => m.type === "registered"),
      `${p.name} should register`,
    );
  }
  peers.forEach((p, i) => {
    assert.strictEqual(
      counts[i],
      PEER_COUNT,
      `${p.name} should see all ${String(PEER_COUNT)} agents (islanded peers see fewer)`,
    );
  });

  console.log("\n✓ All peers converged on one mesh.");
}

main().catch((err: unknown) => {
  console.error("Concurrent-start test failed:", err);
  process.exit(1);
});
