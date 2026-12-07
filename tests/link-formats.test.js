// Regression tests for link import/export formats.
//
// Covers the two formats the UI offers:
//   - kafka-manager: JSON produced by Export (name / url / host / favorite / group)
//   - kafka offset: Offset Explorer style XML (<cluster> + <bootstrapServers>)
//
// Usage:
//   npm i jsdom --no-save
//   node tests/link-formats.test.js
const fs = require("fs");
const path = require("path");
const { JSDOM, VirtualConsole } = require("jsdom");

const ROOT = path.resolve(__dirname, "..");
const UI = path.join(ROOT, "ui");
const css = fs.readFileSync(path.join(UI, "styles.css"), "utf8");
const app = fs.readFileSync(path.join(UI, "app.js"), "utf8");

const mock = `
window.dbxPlugin = {
  ready: Promise.resolve({}),
  contributionId: "com.guoba.kafka-manager.workbench",
  context: { connectionId: "conn-1", connectionName: "dbx-cluster" },
  locale: "zh-CN",
  theme: { appearance: "light", tokens: {} },
  invoke: async (method, params) => {
    window.__lastInvoke = { method, params };
    if (method === "kafka/topics") return { topics: [], count: 0 };
    throw new Error("unexpected " + method);
  },
  connections: { list: async () => [{ id: "conn-1", name: "dbx-cluster", host: "10.0.0.9:9092", type: "kafka-manager" }] },
  copy: async () => {},
  onContext: () => () => {},
  storage: { get: async () => null, set: async () => {}, delete: async () => {} },
};
`;

const template = fs.readFileSync(path.join(UI, "index.html"), "utf8")
  .replace(/<link rel="stylesheet" href="styles\.css" \/>/, `<style>${css}</style>`)
  .replace(/<script src="app\.js"><\/script>/, `<script>${mock}</script><script>${app}</script>`);

const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

let failures = 0;
function check(label, condition, detail) {
  if (condition) {
    console.log("ok   -", label);
  } else {
    failures++;
    console.log("FAIL -", label, detail === undefined ? "" : `(${JSON.stringify(detail)})`);
  }
}

(async () => {
  const virtualConsole = new VirtualConsole();
  virtualConsole.on("jsdomError", (e) => console.log("jsdom:", e.message));
  const dom = new JSDOM(template, { runScripts: "dangerously", virtualConsole, pretendToBeVisual: true, url: "http://localhost/" });
  const { window } = dom;
  await wait(500);

  // ---- kafka-manager JSON -------------------------------------------------
  const json = JSON.stringify({
    format: "kafka-manager",
    version: 1,
    groups: ["生产", "测试"],
    links: [
      { name: "uat-正式", url: "http://kafka-manager.example.com/clusters/uat", host: "10.0.0.11:9092", favorite: true, group: "生产" },
      { name: "模拟", url: "", host: "10.0.0.21:9092,10.0.0.22:9092", favorite: false, group: "测试" },
    ],
  });
  const parsedJson = window.parseLinkImport(json, "auto");
  check("json format detected", parsedJson.format === "kafka-manager", parsedJson.format);
  check("json link count", parsedJson.links.length === 2, parsedJson.links.length);
  check("json keeps url", parsedJson.links[0].url === "http://kafka-manager.example.com/clusters/uat", parsedJson.links[0].url);
  check("json keeps host list", parsedJson.links[1].host === "10.0.0.21:9092,10.0.0.22:9092", parsedJson.links[1].host);
  check("json keeps favorite", parsedJson.links[0].favorite === true);

  const bare = window.parseLinkImport(JSON.stringify([{ name: "a", bootstrapServers: "h1:9092" }]), "kafka-manager");
  check("bare array accepted", bare.links.length === 1 && bare.links[0].host === "h1:9092", bare.links);

  // ---- kafka offset XML ---------------------------------------------------
  const xml = `<?xml version="1.0" encoding="UTF-8"?>
<offsetExplorer version="1">
  <clusters>
    <cluster>
      <name>生产集群</name>
      <bootstrapServers>PLAINTEXT://10.1.0.5:9092</bootstrapServers>
      <url>http://cmak.prod:9000</url>
    </cluster>
    <cluster name="测试集群" bootstrapServers="10.1.0.6:9092" />
  </clusters>
</offsetExplorer>`;
  const parsedXml = window.parseLinkImport(xml, "auto");
  check("xml format detected", parsedXml.format === "kafka-offset", parsedXml.format);
  check("xml link count", parsedXml.links.length === 2, parsedXml.links.length);
  check("xml strips protocol prefix", parsedXml.links[0].host === "10.1.0.5:9092", parsedXml.links[0].host);
  check("xml attribute fallback", parsedXml.links[1].name === "测试集群" && parsedXml.links[1].host === "10.1.0.6:9092", parsedXml.links[1]);

  // Offset Explorer's own export: attributes only, plus a <groups> block that
  // must not be mistaken for a cluster.
  const nativeXml = `<?xml version="1.0" encoding="UTF-8" standalone="no"?>
<connections>
    <connection bootstrap_servers="kafka75.example.com:9092,kafka76.example.com:9092" broker_security_type="PLAINTEXT" chroot="/" group="Clusters" groupId="1" host="" jaas_config="" name="uat-正式-trade集群" port="2181" sasl_mechanism="PLAIN" version="VERSION_4_3_0"/>
    <groups>
        <group id="1" name="Clusters"/>
    </groups>
</connections>`;
  const parsedNative = window.parseLinkImport(nativeXml, "auto");
  check("native oe file parsed", parsedNative.links.length === 1, parsedNative.links.length);
  check("native oe name", parsedNative.links[0].name === "uat-正式-trade集群", parsedNative.links[0].name);
  check("native oe brokers", parsedNative.links[0].host === "kafka75.example.com:9092,kafka76.example.com:9092", parsedNative.links[0].host);
  check("native oe groups block ignored", parsedNative.links.length === 1);

  // ---- import into a chosen group ----------------------------------------
  const result = window.addImportedLinks(parsedJson.links, "导入分组");
  check("import adds both", result.added === 2 && result.skipped === 0, result);
  const again = window.addImportedLinks(parsedJson.links, "导入分组");
  check("duplicates skipped", again.added === 0 && again.skipped === 2, again);

  const groupHead = [...window.document.querySelectorAll(".link-group-head .label")]
    .some((node) => node.textContent === "导入分组");
  check("group rendered in sidebar", groupHead);
  const rows = window.document.querySelectorAll('[data-action="open-link"]');
  check("rows rendered", rows.length === 2, rows.length);
  check("dbx connections are not listed", ![...window.document.querySelectorAll(".link-group-head .label")]
    .some((node) => node.textContent === "DBX 连接"));

  // ---- export -------------------------------------------------------------
  const exported = JSON.parse(window.buildLinkExport("kafka-manager", false));
  const sample = exported.links.find((item) => item.name === "uat-正式");
  check("export has name", !!sample);
  check("export has url", sample && sample.url === "http://kafka-manager.example.com/clusters/uat");
  check("export has host", sample && sample.host === "10.0.0.11:9092");
  check("export has favorite", sample && sample.favorite === true);
  check("export has group", sample && sample.group === "导入分组", sample && sample.group);
  check("export keeps group list", exported.groups.includes("导入分组"), exported.groups);

  const onlyFav = JSON.parse(window.buildLinkExport("kafka-manager", true));
  check("favourite scope filters", onlyFav.links.length === 1 && onlyFav.links[0].favorite === true, onlyFav.links.length);

  // ---- per-group import / export ------------------------------------------
  const groupExport = JSON.parse(window.buildLinkExport("kafka-manager", "group:导入分组"));
  check("group export filters by group", groupExport.links.length === 2, groupExport.links.length);
  check("group export filename", window.exportFileName("kafka-manager", "group:导入分组").includes("导入分组"));

  check("no import/export icons in the shelf header", !window.document.getElementById("btn-import-links") && !window.document.getElementById("btn-export-links"));

  const merged = window.parseImportSources([JSON.stringify([{ name: "A", host: "a:9092" }]), JSON.stringify([{ name: "B", host: "b:9092" }])], "kafka-manager");
  check("multi-file merge", merged.files === 2 && merged.links.length === 2, merged);

  window.importLinksModal(null, "导入分组");
  await wait(60);
  check("import preselects the group", window.document.getElementById("imp-group").value === "导入分组");
  window.closeModal();
  window.exportLinksModal("导入分组");
  check("export preselects the group", window.document.getElementById("exp-scope").value === "group:导入分组");
  window.closeModal();

  const xmlOut = window.buildLinkExport("kafka-offset", false);
  check("xml export uses <connections>", xmlOut.includes("<connections>") && xmlOut.includes("</connections>"));
  check("xml export uses oe attributes", xmlOut.includes('<connection bootstrap_servers="10.0.0.11:9092"'));
  check("xml export keeps groups", xmlOut.includes('<group id="1" name="导入分组"/>'), xmlOut.slice(-180));
  check("xml export omits non-oe fields", !/\s(url|favorite)=/.test(xmlOut));
  check("xml export is well formed", !new window.DOMParser().parseFromString(xmlOut, "application/xml").getElementsByTagName("parsererror").length);

  // round-trip: our XML export parses back to the same hosts
  const roundTrip = window.parseLinkImport(xmlOut, "kafka-offset");
  check("xml round-trip hosts", roundTrip.links.map((item) => item.host).sort().join("|")
    === ["10.0.0.11:9092", "10.0.0.21:9092,10.0.0.22:9092"].sort().join("|"), roundTrip.links.map((item) => item.host));

  // ---- opening a link switches the cluster --------------------------------
  const firstRow = window.document.querySelector('[data-action="open-link"]');
  firstRow.dispatchEvent(new window.MouseEvent("click", { bubbles: true }));
  await wait(500);
  const sub = window.document.getElementById("view-sub").textContent;
  check("switching shows the link name", sub.includes("uat-正式"), sub);
  const sent = window.__lastInvoke && window.__lastInvoke.params;
  check("switch sends the link host", sent && sent.connection && sent.connection.host === "10.0.0.11:9092", sent && sent.connection);
  check("switch sends no DBX connection id", sent && sent.connectionId && String(sent.connectionId).startsWith("link:"), sent && sent.connectionId);

  // ---- context-menu entry points -----------------------------------------
  check("preset: kafka-manager menu", window.importPresetFromContribution("com.guoba.kafka-manager.import.manager") === "kafka-manager");
  check("preset: kafka-offset menu", window.importPresetFromContribution("com.guoba.kafka-manager.import.offset") === "kafka-offset");
  check("preset: normal workbench", window.importPresetFromContribution("com.guoba.kafka-manager.workbench") === null);
  check("export preset: kafka-manager", window.exportPresetFromContribution("com.guoba.kafka-manager.export.manager") === "kafka-manager");
  check("export preset: kafka-offset", window.exportPresetFromContribution("com.guoba.kafka-manager.export.offset") === "kafka-offset");
  // The host may hand over the menu id instead of the workbench id.
  check("preset: menu id import-manager", window.importPresetFromContribution("com.guoba.kafka-manager.menu.import-manager") === "kafka-manager");
  check("preset: menu id export-offset", window.exportPresetFromContribution("com.guoba.kafka-manager.menu.export-offset") === "kafka-offset");

  // Launching the import workbench directly must open the dialog on its format.
  const tplOffset = template.replace(
    'contributionId: "com.guoba.kafka-manager.workbench"',
    'contributionId: "com.guoba.kafka-manager.import.offset"',
  );
  const domOffset = new JSDOM(tplOffset, { runScripts: "dangerously", virtualConsole, pretendToBeVisual: true, url: "http://localhost/" });
  await wait(700);
  const offsetFormat = domOffset.window.document.getElementById("imp-format");
  check("menu entry opens import dialog", !!offsetFormat);
  check("menu entry preselects its format", offsetFormat && offsetFormat.value === "kafka-offset", offsetFormat && offsetFormat.value);
  domOffset.window.close();

  const tplExport = template.replace(
    'contributionId: "com.guoba.kafka-manager.workbench"',
    'contributionId: "com.guoba.kafka-manager.export.offset"',
  );
  const domExport = new JSDOM(tplExport, { runScripts: "dangerously", virtualConsole, pretendToBeVisual: true, url: "http://localhost/" });
  await wait(700);
  const exportFormat = domExport.window.document.getElementById("exp-format");
  check("export menu opens export dialog", !!exportFormat);
  check("export menu preselects its format", exportFormat && exportFormat.value === "kafka-offset", exportFormat && exportFormat.value);
  domExport.window.close();

  // When the host only exposes the tab title (menu label), the intent still
  // has to resolve - otherwise the menu items look dead.
  const tplTitle = template.replace(
    'contributionId: "com.guoba.kafka-manager.workbench"',
    'contributionId: "com.guoba.kafka-manager.workbench", workbench: { getTitle: async () => "导出 kafka offset" }',
  );
  const domTitle = new JSDOM(tplTitle, { runScripts: "dangerously", virtualConsole, pretendToBeVisual: true, url: "http://localhost/" });
  await wait(700);
  const titleFormat = domTitle.window.document.getElementById("exp-format");
  check("title fallback opens export dialog", !!titleFormat);
  check("title fallback picks the format", titleFormat && titleFormat.value === "kafka-offset", titleFormat && titleFormat.value);
  domTitle.window.close();

  console.log(failures ? `\n${failures} check(s) failed` : "\nall checks passed");
  window.close();
  process.exit(failures ? 1 : 0);
})();
