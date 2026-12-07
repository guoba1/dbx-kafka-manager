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
  const versionedIds = new Set([`${manifest.id}.workbench`]);
  Object.entries(zh.contributions).forEach(([id, contribution]) => {
    if (!contribution.label) return;
    const base = manifest.contributions.find((item) => item.id === id);
    assert.ok(base, `localized contribution ${id} does not exist in the manifest`);
    // Entry points carry the version; context menus and import workbenches keep
    // their functional labels and must simply match the base manifest.
    const carriesVersion = base.type === "connection-provider" || versionedIds.has(base.id);
    assert.strictEqual(contribution.label, carriesVersion ? expected : base.label, id);
  });
});
check("backend pluginVersion matches manifest", () => {
  const match = backend.match(/pluginVersion = "([^"]+)"/);
  assert.ok(match, "pluginVersion not found in backend/main.go");
  assert.strictEqual(match[1], manifest.version);
});
check("context menus point at real workbenches", () => {
  const workbenches = new Set(manifest.contributions.filter((item) => item.type === "workbench").map((item) => item.id));
  const menus = manifest.contributions.filter((item) => item.type === "context-menu");
  // The import/export entries are hidden for now (kept in
  // tools/context-menu-contributions.json), so zero menus is valid.
  menus.forEach((menu) => {
    assert.strictEqual(menu.menu, "connection");
    assert.strictEqual(menu.action.type, "open-workbench");
    assert.ok(workbenches.has(menu.action.workbench), `${menu.id} -> ${menu.action.workbench}`);
  });
});
check("functional labels stay unversioned", () => {
  manifest.contributions
    .filter((item) => item.type === "context-menu" || /\.(import|export)\./.test(item.id))
    .forEach((item) => assert.ok(!item.label.startsWith("kafka-Manager-"), `${item.id}: ${item.label}`));
});
check("plugin id prefix is com.guoba", () => {
  assert.ok(manifest.id.startsWith("com.guoba."), manifest.id);
});

console.log(failures ? `\n${failures} check(s) failed` : "\nall checks passed");
process.exit(failures ? 1 : 0);
