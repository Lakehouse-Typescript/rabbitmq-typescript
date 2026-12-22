import { stat } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";

const packageDirectory = dirname(fileURLToPath(new URL("../package.json", import.meta.url)));
for (const relativePath of ["wasm/raft_wasm.js", "wasm/raft_wasm_bg.wasm"]) {
  const artifactPath = join(packageDirectory, relativePath);
  const artifact = await stat(artifactPath).catch(() => undefined);
  if (artifact === undefined || !artifact.isFile() || artifact.size === 0) {
    throw new Error("Required WebAssembly artifact is missing: " + relativePath);
  }
}
