// Guards the rule that makes two installed builds distinguishable:
// the visible name must be `kafka-Manager-<version>`, everywhere DBX reads it,
// and the sidecar version must match the manifest.
//
// Usage: node tests/manifest-naming.test.js
const assert = require("assert");
const fs = require("fs");
const path = require("path");

const ROOT = path.resolve(__dirname, "..");
const manifest = JSON.parse(fs.readFileSync(path.join(ROOT, "manifest.json"), "utf8"));
const backend = fs.readFileSync(path.join(ROOT, "backend", "main.go"), "utf8");

let failures = 0;
function check(label, fn) {
  try {
    fn();
    console.log("ok   -", label);
  } catch (error) {
    failures++;
    console.log("FAIL -", label, ":", error.message);
  }
}

const expected = `kafka-Manager-${manifest.version}`;

check("manifest.name carries the version", () => assert.strictEqual(manifest.name, expected));
check("connection label carries the version", () => {
  const contribution = manifest.contributions.find((item) => item.type === "connection-provider");
  assert.ok(contribution, "connection-provider contribution missing");
  assert.strictEqual(contribution.label, expected);
});
check("workbench label carries the version", () => {
  const contribution = manifest.contributions.find((item) => item.type === "workbench");
  assert.ok(contribution, "workbench contribution missing");
  assert.strictEqual(contribution.label, expected);
});
check("zh-CN localization stays in sync", () => {
  const zh = manifest.localizations["zh-CN"];
  assert.strictEqual(zh.name, expected);
  Object.entries(zh.contributions).forEach(([id, contribution]) => {
    if (contribution.label) assert.strictEqual(contribution.label, expected, id);
  });
});
check("backend pluginVersion matches manifest", () => {
  const match = backend.match(/pluginVersion = "([^"]+)"/);
  assert.ok(match, "pluginVersion not found in backend/main.go");
  assert.strictEqual(match[1], manifest.version);
});
check("plugin id prefix is com.guoba", () => {
  assert.ok(manifest.id.startsWith("com.guoba."), manifest.id);
});

console.log(failures ? `\n${failures} check(s) failed` : "\nall checks passed");
process.exit(failures ? 1 : 0);
