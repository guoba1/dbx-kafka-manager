// Regression check for the consumer-group DOM XSS reported in review.
//
// A group name is attacker-controlled. Before the fix it round-tripped through
// data-group -> dataset (entities decoded) and was interpolated into the modal
// title, so <img src=x onerror=...> became a live element. Because the workbench
// CSP allows inline handlers, that script could call kafka/deleteTopic over RPC.
//
// Usage:
//   npm i jsdom --no-save
//   node tests/group-name-xss.js
//
// Exits 0 when the name is rendered as text, 1 when it is parsed as HTML.
const fs = require("fs");
const { JSDOM, VirtualConsole } = require("jsdom");

const path = require("path");
const ROOT = path.resolve(__dirname, "..");
const UI = path.join(ROOT, "ui");
const css = fs.readFileSync(path.join(UI, "styles.css"), "utf8");
const app = fs.readFileSync(path.join(UI, "app.js"), "utf8");

const EVIL = '<img src=x onerror="window.__xss=1">';

const topics = [{ name: "pe-trade-topic", partitions: 2, replicas: 1, internal: false }];
const groups = [
  { group: EVIL, state: "Stable", members: 1, partitions: 2, lag: 12 },
];
const partitions = [
  { id: 0, leader: 0, replicas: [0], isr: [0], start: 0, end: 100, count: 100 },
  { id: 1, leader: 0, replicas: [0], isr: [0], start: 0, end: 100, count: 100 },
];

const responses = {
  "kafka/topics": { topics, count: 1 },
  "kafka/topicGroups": { topic: "pe-trade-topic", groups, scanned: 1, truncated: false },
  "kafka/groupDetail": {
    group: EVIL,
    rows: partitions.map((p) => ({ topic: "pe-trade-topic", partition: p.id, committed: 90, end: 100, lag: 10 })),
    totalLag: 20,
  },
  "kafka/messages": { topic: "pe-trade-topic", messages: [], elapsedMs: 1, partial: false, next: null },
};

const mock = `
window.dbxPlugin = {
  ready: Promise.resolve({}),
  contributionId: "com.guoba.kafka-manager.workbench",
  context: { connectionId: "conn-1", connectionName: "test-cluster" },
  locale: "zh-CN",
  theme: { appearance: "light", tokens: {} },
  capabilities: { storage: true },
  invoke: async (method) => {
    const value = ${JSON.stringify(responses)}[method];
    if (value === undefined) throw new Error("unknown " + method);
    return JSON.parse(JSON.stringify(value));
  },
  connections: { list: async () => [{ id: "conn-1", name: "test-cluster", type: "kafka-manager" }] },
  copy: async () => {},
  onContext: () => () => {},
  storage: { get: async () => null, set: async () => {}, delete: async () => {} },
};
`;

const template = fs.readFileSync(path.join(UI, "index.html"), "utf8")
  .replace(/<link rel="stylesheet" href="styles\.css" \/>/, `<style>${css}</style>`)
  .replace(/<script src="app\.js"><\/script>/, `<script>${mock}</script><script>${app}</script>`);

const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

(async () => {
  const virtualConsole = new VirtualConsole();
  const errors = [];
  virtualConsole.on("jsdomError", (e) => errors.push(e.message));
  const dom = new JSDOM(template, { runScripts: "dangerously", virtualConsole, pretendToBeVisual: true });
  const { window } = dom;
  await wait(400);

  document_topic: {
    const row = window.document.querySelector("#tree .tree-topic[data-topic]");
    row.dispatchEvent(new window.MouseEvent("click", { bubbles: true }));
    await wait(500);
  }

  const groupsBtn = window.document.querySelector('[data-action="topic-groups"]');
  groupsBtn.dispatchEvent(new window.MouseEvent("click", { bubbles: true }));
  await wait(500);

  const lagBtn = window.document.querySelector('[data-action="group-lag"]');
  if (!lagBtn) {
    console.log("FAIL: 查看 Lag 按钮不存在");
    process.exit(1);
  }
  lagBtn.dispatchEvent(new window.MouseEvent("click", { bubbles: true }));
  await wait(500);

  const modal = window.document.querySelector(".modal");
  const head = modal && modal.querySelector(".modal-head span");
  const injected = window.document.querySelector(".modal img");
  console.log("modal rendered :", !!modal);
  console.log("title text     :", JSON.stringify(head ? head.textContent.slice(0, 60) : null));
  console.log("injected <img> :", !!injected);
  console.log("window.__xss   :", window.__xss === undefined ? "undefined (ok)" : window.__xss);
  if (errors.length) console.log("console errors :", errors.join(" | "));

  const ok = !!modal && !injected && window.__xss === undefined
    && head && head.textContent.includes(EVIL);
  console.log(ok ? "PASS: 组名按纯文本渲染" : "FAIL: 组名仍被当作 HTML");
  window.close();
  process.exit(ok ? 0 : 1);
})();
