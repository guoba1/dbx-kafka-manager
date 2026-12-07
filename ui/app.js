/* Kafka Manager for DBX — sandboxed workbench UI.
   Talks to the Go sidecar only through window.dbxPlugin.invoke(). */

const dbx = window.dbxPlugin;

const FAV_SCHEMA = 2;
const MAX_MESSAGES = 10000;

const state = {
  connections: [],
  activeId: null,
  clusters: new Map(), // id -> { loading, error, loaded, topics: [] }
  filter: '',
  topicFilter: '',
  favCollapsed: false,
  favorites: [], // { clusterId, clusterName, topic, desc, at }
  view: { name: 'topics', clusterId: null, topic: null },
  messages: [],
  selected: null,
  partitions: [],
  lastElapsed: 0,
  lastTimings: null,
  lastLanes: 1,
  lastScanned: 0,
  autoFilling: false,
  fillCancelled: false,
  cursor: null,
  partial: false,
  query: { partition: -1, mode: 'latest', offset: 0, count: 100, search: '' },
  groups: [],
  groupsTruncated: false,
  colWidths: {},
  sidebarWidth: 300,
  detailHeight: 280,
};

const el = (id) => document.getElementById(id);
const esc = (value) =>
  String(value == null ? '' : value).replace(/[&<>"']/g, (c) => ({
    '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;',
  }[c]));

function icon(name, size = 13) {
  const paths = {
    caret: '<path d="M5.5 3.5l4.5 4.5-4.5 4.5" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"/>',
    search: '<circle cx="7" cy="7" r="4.2" fill="none" stroke="currentColor" stroke-width="1.7"/><path d="M10.2 10.2L14 14" stroke="currentColor" stroke-width="1.7" stroke-linecap="round"/>',
    eye: '<path d="M1.5 8S4 3.5 8 3.5 14.5 8 14.5 8 12 12.5 8 12.5 1.5 8 1.5 8z" fill="none" stroke="currentColor" stroke-width="1.4"/><circle cx="8" cy="8" r="1.9" fill="none" stroke="currentColor" stroke-width="1.4"/>',
    arrow: '<path d="M3 8h9M8.5 4.5L12 8l-3.5 3.5" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"/>',
    trash: '<path d="M3 4.5h10M6.5 4.5V3h3v1.5M5 4.5l.6 8.5h4.8L11 4.5" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round"/>',
    copy: '<rect x="5" y="5" width="8" height="8" rx="1.5" fill="none" stroke="currentColor" stroke-width="1.4"/><path d="M10.5 5V3.5A1.5 1.5 0 009 2H3.5A1.5 1.5 0 002 3.5V9a1.5 1.5 0 001.5 1.5H5" fill="none" stroke="currentColor" stroke-width="1.4"/>',
    topic: '<rect x="2" y="3.2" width="12" height="2.8" rx="1" fill="none" stroke="currentColor" stroke-width="1.3"/><rect x="2" y="10" width="12" height="2.8" rx="1" fill="none" stroke="currentColor" stroke-width="1.3"/>',
  };
  return `<svg width="${size}" height="${size}" viewBox="0 0 16 16" aria-hidden="true">${paths[name] || ''}</svg>`;
}

function starIcon(filled, size = 13) {
  const fill = filled ? '#f5b301' : 'none';
  const stroke = filled ? '#f5b301' : 'currentColor';
  return `<svg width="${size}" height="${size}" viewBox="0 0 16 16" aria-hidden="true">
    <path d="M8 2.3l1.8 3.6 4 .6-2.9 2.8.7 4L8 11.4 4.4 13.3l.7-4L2.2 6.5l4-.6z"
      fill="${fill}" stroke="${stroke}" stroke-width="1.2" stroke-linejoin="round"/></svg>`;
}

function lsGet(key) {
  try {
    const raw = window.localStorage.getItem(key);
    return raw ? JSON.parse(raw) : null;
  } catch (error) {
    return null;
  }
}

function lsSet(key, value) {
  try {
    window.localStorage.setItem(key, JSON.stringify(value));
  } catch (error) {
    /* quota or sandbox: cache is optional */
  }
}

function toast(message, kind) {
  const node = el('toast');
  node.textContent = message;
  node.className = 'toast is-on' + (kind === 'error' ? ' is-error' : '');
  clearTimeout(toast.timer);
  toast.timer = setTimeout(() => { node.className = 'toast'; }, 2600);
}

function setLoading(on) {
  el('loading').className = 'loading-bar' + (on ? ' is-on' : '');
}

function formatTime(ms) {
  if (!ms) return '-';
  const date = new Date(ms);
  const pad = (n) => String(n).padStart(2, '0');
  return `${date.getFullYear()}/${pad(date.getMonth() + 1)}/${pad(date.getDate())} ${pad(date.getHours())}:${pad(date.getMinutes())}:${pad(date.getSeconds())}`;
}

function prettyJson(raw) {
  if (typeof raw !== 'string' || !raw) return null;
  const trimmed = raw.trim();
  if (!trimmed.startsWith('{') && !trimmed.startsWith('[')) return null;
  try {
    return JSON.stringify(JSON.parse(trimmed), null, 2);
  } catch (error) {
    return null;
  }
}

function highlightJson(raw) {
  const pattern = /("(?:\\.|[^"\\])*")(\s*:)?|\b(true|false|null)\b|(-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)/g;
  let out = '';
  let last = 0;
  let match;
  while ((match = pattern.exec(raw)) !== null) {
    out += esc(raw.slice(last, match.index));
    if (match[1]) {
      const cls = match[2] ? 'json-key' : 'json-string';
      out += `<span class="${cls}">${esc(match[1])}</span>`;
      if (match[2]) out += esc(match[2]);
    } else if (match[3]) {
      out += `<span class="json-bool">${match[3]}</span>`;
    } else {
      out += `<span class="json-number">${match[4]}</span>`;
    }
    last = pattern.lastIndex;
  }
  return out + esc(raw.slice(last));
}

/* ------------------------------------------------------------------ data */

async function invoke(method, params, timeoutMs = 45000) {
  return dbx.invoke(method, params, { timeoutMs });
}

function clusterState(id) {
  if (!state.clusters.has(id)) {
    state.clusters.set(id, { loading: false, error: null, loaded: false, topics: [] });
  }
  return state.clusters.get(id);
}

function connectionById(id) {
  return state.connections.find((item) => item.id === id) || null;
}

function clusterLabel(id) {
  const conn = connectionById(id);
  return conn ? conn.name : id;
}

function paramsFor(id) {
  const params = { connectionId: id };
  const conn = connectionById(id);
  if (conn) {
    params.connection = {
      id: conn.id,
      name: conn.name,
      host: conn.host,
      port: conn.port,
      config: conn.config || {},
      secret: {},
    };
  }
  return params;
}

async function loadTopics(id, force) {
  const entry = clusterState(id);
  if (!id || entry.loading) return entry;
  if (entry.loaded && !force) return entry;
  entry.loading = true;
  entry.error = null;
  renderTree();
  setLoading(true);
  try {
    const result = await invoke('kafka/topics', { ...paramsFor(id), refresh: !!force });
    entry.topics = result.topics || [];
    entry.loaded = true;
    lsSet(`km:topics:${id}`, { at: Date.now(), topics: entry.topics });
  } catch (error) {
    entry.error = error.message || String(error);
    entry.topics = [];
    entry.loaded = false;
  } finally {
    entry.loading = false;
    setLoading(false);
    renderTree();
  }
  return entry;
}

function partitionCount(clusterId, topic) {
  const entry = clusterState(clusterId);
  const found = entry.topics.find((item) => item.name === topic);
  return found ? found.partitions : 0;
}

/* ------------------------------------------------------------------ table */

function columnWidths(tableId, columns) {
  if (!state.colWidths[tableId]) {
    state.colWidths[tableId] = columns.map((column) => column.width || 0);
  }
  const widths = state.colWidths[tableId];
  while (widths.length < columns.length) widths.push(columns[widths.length].width || 0);
  return widths;
}

function tableHtml(tableId, columns, items, options = {}) {
  const widths = columnWidths(tableId, columns);
  const hasFlex = widths.some((width) => !width);
  const total = widths.reduce((sum, width) => sum + width, 0);
  // With a flex column the table fills its container; once every column has an
  // explicit width the table must be exactly that sum, otherwise the browser
  // redistributes the slack and dragging one column shifts all the others.
  const style = !hasFlex && total ? ` style="width:${total}px"` : '';
  const colgroup = widths.map((width) => (width ? `<col style="width:${width}px">` : '<col>')).join('');
  const head = columns.map((column, index) =>
    `<th class="${column.cls || ''}">${esc(column.label)}<span class="col-resizer" data-table="${tableId}" data-col="${index}"></span></th>`).join('');
  const rows = items.length
    ? items.map((item, index) => {
      const attr = options.rowAttr ? options.rowAttr(item, index) : '';
      const cells = columns.map((column) => {
        const content = column.render ? column.render(item, index) : esc(item[column.key] == null ? '' : item[column.key]);
        const title = column.title ? ` title="${esc(column.title(item))}"` : '';
        return `<td class="${column.cls || ''}"${title}>${content}</td>`;
      }).join('');
      return `<tr ${attr}>${cells}</tr>`;
    }).join('')
    : `<tr><td colspan="${columns.length}"><div class="empty" style="min-height:${options.emptyHeight || 170}px">
        <strong>${esc(options.empty || '暂无数据')}</strong>${options.emptyHint ? `<span>${esc(options.emptyHint)}</span>` : ''}</div></td></tr>`;
  return `<table class="grid" data-table="${tableId}"${style}><colgroup>${colgroup}</colgroup>
    <thead><tr>${head}</tr></thead><tbody>${rows}</tbody></table>`;
}

function applyColumnWidths(table, widths) {
  const cols = table.querySelectorAll('colgroup col');
  widths.forEach((width, index) => {
    if (cols[index]) cols[index].style.width = width ? width + 'px' : '';
  });
  const hasFlex = widths.some((width) => !width);
  const total = widths.reduce((sum, width) => sum + width, 0);
  table.style.width = hasFlex || !total ? '100%' : `${total}px`;
}

/* ------------------------------------------------------------------ sidebar */

function normalizeConnections(raw) {
  let list = raw;
  if (!Array.isArray(list)) {
    if (list && Array.isArray(list.connections)) list = list.connections;
    else if (list && Array.isArray(list.items)) list = list.items;
    else if (list && typeof list === 'object') list = Object.values(list);
    else list = [];
  }
  return list.map((raw) => {
    // The list API has shown both flat entries and { connection: {...} } wrappers.
    const item = raw && raw.connection ? raw.connection : (raw || {});
    return {
      id: item.id || item.connectionId || raw.id || raw.connectionId || '',
      name: item.name || item.displayName || item.display_name || raw.name || item.id || raw.id || '',
      host: item.host || (item.config && item.config.host) || '',
      port: item.port || (item.config && item.config.port) || 9092,
      type: String(item.type || item.databaseType || item.database_type || raw.type || ''),
      config: item.config || {},
    };
  }).filter((item) => item.id);
}

function contextConnectionId(context) {
  if (!context) return '';
  const nested = context.connection || {};
  return context.connectionId || context.connection_id || nested.id || context.id || '';
}

async function loadConnections() {
  const context = dbx.context || {};
  const activeId = contextConnectionId(context);
  let list = [];
  try {
    list = normalizeConnections(await dbx.connections.list({}));
  } catch (error) {
    list = [];
  }
  // Only kafka connections belong in the switcher: DBX happily returns every
  // saved connection (redis, mysql, gitlab, ...).
  list = list.filter((item) => !item.type || /kafka/i.test(item.type));
  if (activeId && !list.some((item) => item.id === activeId)) {
    list.unshift({
      id: activeId,
      name: context.connectionName || context.name || activeId,
      host: context.host || (context.connection && context.connection.host) || '',
      port: context.port || (context.connection && context.connection.port) || 9092,
      type: 'kafka',
      config: context.config || (context.connection && context.connection.config) || {},
    });
  }
  state.connections = list;
  // The workbench context is authoritative: falling back to "the first saved
  // connection" made two tabs of different clusters share one identity, which
  // is what leaked favourites across clusters.
  state.activeId = activeId || (list[0] ? list[0].id : null);
}

function topicIsActive(topic) {
  return state.view.topic === topic && ['messages', 'groups', 'detail'].includes(state.view.name);
}

/* --------------------------------------------------------------- favorites */

function favKey(clusterId, topic) {
  return `${clusterId}::${topic}`;
}

function sameCluster(favorite, clusterId) {
  return !!clusterId && favorite.clusterId === clusterId;
}

function findFavorite(clusterId, topic) {
  return state.favorites.find((item) => item.topic === topic && sameCluster(item, clusterId)) || null;
}

async function loadFavorites() {
  try {
    const saved = dbx.storage ? await dbx.storage.get('favorites') : null;
    // Legacy builds stored a bare array keyed only by a fallback name, which
    // made favourites leak between clusters. Reset once, then keep the schema.
    if (Array.isArray(saved)) {
      state.favorites = [];
      persistFavorites();
      return;
    }
    state.favorites = saved && saved.v === FAV_SCHEMA && Array.isArray(saved.items) ? saved.items : [];
  } catch (error) {
    state.favorites = [];
  }
}

function persistFavorites() {
  lsSet('km:favorites', { v: FAV_SCHEMA, items: state.favorites });
  if (!dbx.storage) return;
  dbx.storage.set('favorites', { v: FAV_SCHEMA, items: state.favorites }).catch(() => {});
}

function upsertFavorite(clusterId, topic, desc) {
  const existing = findFavorite(clusterId, topic);
  if (existing) {
    existing.desc = desc;
    existing.at = Date.now();
  } else {
    const name = clusterLabel(clusterId);
    state.favorites.unshift({
      clusterId,
      clusterName: name === clusterId ? '' : name,
      topic,
      desc,
      at: Date.now(),
    });
  }
  persistFavorites();
  renderFavorites();
  renderTree();
  if (state.view.name === 'messages') renderMessagesView();
}

function removeFavorite(clusterId, topic) {
  state.favorites = state.favorites.filter((item) => !(item.topic === topic && sameCluster(item, clusterId)));
  persistFavorites();
  renderFavorites();
  renderTree();
  if (state.view.name === 'messages') renderMessagesView();
}

function renderFavorites() {
  // Favourites belong to the cluster you are looking at: showing another
  // cluster's picks here made the cards point at unreachable connections.
  const visible = state.favorites.filter((item) => sameCluster(item, state.activeId));
  el('fav-count').textContent = String(visible.length);
  const button = el('btn-favorites');
  button.classList.toggle('is-collapsed', state.favCollapsed);
  const list = el('fav-list');
  if (!visible.length) {
    list.hidden = true;
    list.innerHTML = '';
    return;
  }
  list.hidden = state.favCollapsed;
  list.innerHTML = visible.map((fav) => `
    <div class="fav-card" data-action="open-fav" data-cluster="${esc(fav.clusterId)}" data-topic="${esc(fav.topic)}" title="${esc(fav.topic)}">
      <div class="fav-desc">${esc(fav.desc)}</div>
      <div class="fav-topic">${esc(fav.topic)}</div>
    </div>`).join('');
}

function favoriteModal(clusterId, topic) {
  const existing = findFavorite(clusterId, topic);
  const buttons = [];
  if (existing) {
    buttons.push({
      label: '取消收藏',
      variant: 'danger',
      action: () => {
        removeFavorite(clusterId, topic);
        closeModal();
        toast('已取消收藏');
      },
    });
  }
  buttons.push({ label: '取消', action: closeModal });
  buttons.push({
    label: '保存',
    variant: 'primary',
    action: () => {
      const desc = el('fav-desc').value.trim();
      if (!desc) return toast('请填写描述', 'error');
      upsertFavorite(clusterId, topic, desc);
      closeModal();
      toast(existing ? '收藏已更新' : '已收藏');
    },
  });

  openModal(existing ? '编辑收藏' : '收藏主题', `
    <div class="hint" style="word-break:break-all">${esc(topic)}</div>
    <label>描述（会显示在收藏列表和标题后面）
      <input class="field" id="fav-desc" value="${esc(existing ? existing.desc : '')}" placeholder="例如：实时策略结果，排查用" />
    </label>
  `, buttons);
}

function renderTree() {
  const root = el('tree');
  renderFavorites();
  const entry = clusterState(state.activeId);

  if (!state.activeId) {
    root.innerHTML = '<div class="tree-note">还没有 Kafka 连接，先在 DBX 里新建一个。</div>';
    return;
  }
  if (entry.loading && !entry.topics.length) {
    root.innerHTML = '<div class="tree-note">正在加载主题…</div>';
    return;
  }
  if (entry.error) {
    root.innerHTML = `<div class="tree-note" style="color:var(--km-danger)">加载失败：${esc(entry.error)}</div>`;
    return;
  }

  const filter = state.filter.trim().toLowerCase();
  const matched = entry.topics.filter((topic) => !filter || topic.name.toLowerCase().includes(filter));
  const cap = 400;
  const html = matched.slice(0, cap).map((topic) => {
    const selected = topicIsActive(topic.name);
    const favorite = findFavorite(state.activeId, topic.name);
    // The sidebar is a topic index only: partitions are picked from the
    // toolbar, so expanding rows here just pushed useful topics off screen.
    return `<div class="tree-topic${selected ? ' is-selected' : ''}" data-action="open-topic" data-topic="${esc(topic.name)}" title="${esc(topic.name)}">
        ${icon('topic', 11)}<span class="label">${esc(topic.name)}</span>
        <span class="star${favorite ? ' is-fav' : ''}" data-action="toggle-favorite" data-topic="${esc(topic.name)}" title="${favorite ? '已收藏：' + esc(favorite.desc) : '收藏'}">${starIcon(!!favorite)}</span>
      </div>`;
  }).join('');

  const note = matched.length > cap
    ? `<div class="tree-note">匹配 ${matched.length} 个，仅显示前 ${cap} 个，请输入关键字缩小范围</div>`
    : (matched.length === 0 ? '<div class="tree-note">没有匹配的主题</div>' : '');

  root.innerHTML = html + note;
}

/* ------------------------------------------------------------------ views */

function setHeader(title, sub, actions, options = {}) {
  const node = el('view-title');
  if (options.titleHtml) {
    node.innerHTML = options.titleHtml;
  } else {
    node.textContent = title;
  }
  node.classList.toggle('is-topic', !!options.topic);
  el('view-sub').textContent = sub || '';
  el('view-actions').innerHTML = actions || '';
}

function renderTopicsView(clusterId) {
  const entry = clusterState(clusterId);
  const conn = connectionById(clusterId);
  state.view = { name: 'topics', clusterId, topic: null };

  setHeader('主题', `集群: ${conn ? conn.name : clusterId}`, `
    <button class="btn" data-action="refresh-topics">刷新</button>
    <button class="btn primary" data-action="create-topic">创建主题</button>
  `);

  if (entry.loading && !entry.topics.length) {
    el('view-root').innerHTML = '<div class="empty"><strong>正在加载主题…</strong></div>';
    return;
  }
  if (entry.error) {
    el('view-root').innerHTML = `<div class="empty"><strong>无法加载</strong><span>${esc(entry.error)}</span>
      <button class="btn" data-action="refresh-topics" style="margin-top:6px">重试</button></div>`;
    return;
  }

  el('view-root').innerHTML = `<div class="view" style="display:grid;gap:10px;grid-template-rows:auto minmax(0,1fr);overflow:hidden">
      <div class="toolbar">
        <div class="search-wrap">
          ${icon('search', 13)}
          <input class="field" id="topic-search" placeholder="搜索主题…" value="${esc(state.topicFilter)}" />
        </div>
        <span class="stat" style="color:var(--km-text-muted)" id="topic-stats"></span>
      </div>
      <div class="table-wrap" id="topics-table"></div>
    </div>`;

  const search = el('topic-search');
  search.addEventListener('input', () => {
    state.topicFilter = search.value;
    paintTopicsTable(clusterId);
  });
  paintTopicsTable(clusterId);
}

function paintTopicsTable(clusterId) {
  const entry = clusterState(clusterId);
  const filter = state.topicFilter.trim().toLowerCase();
  const rows = entry.topics.filter((topic) => !filter || topic.name.toLowerCase().includes(filter));
  el('topic-stats').textContent = `共 ${entry.topics.length} 个主题${filter ? `，匹配 ${rows.length} 个` : ''}`;

  const columns = [
    { label: '主题名称', key: 'name', width: 0, render: (topic) => `${icon('topic', 11)} ${esc(topic.name)}`, title: (topic) => topic.name },
    { label: '分区', width: 84, cls: 'right mono', render: (topic) => topic.partitions },
    { label: '副本', width: 74, cls: 'right mono', render: (topic) => topic.replicas },
    {
      label: '操作',
      width: 262,
      cls: 'actions',
      render: (topic) => `
        <button class="link-action" data-action="topic-detail" data-topic="${esc(topic.name)}">${icon('eye', 12)} 查看详情</button>
        <button class="link-action" data-action="open-topic" data-topic="${esc(topic.name)}">${icon('arrow', 12)} 查看消息</button>
        <button class="link-action danger" data-action="delete-topic" data-topic="${esc(topic.name)}">${icon('trash', 12)} 删除</button>`,
    },
  ];
  el('topics-table').innerHTML = tableHtml('topics', columns, rows, { empty: '没有匹配的主题' });
}

async function openMessages(clusterId, topic, partition = -1) {
  state.view = { name: 'messages', clusterId, topic };
  state.fillCancelled = true;
  state.messages = [];
  state.selected = null;
  state.lastElapsed = 0;
  state.partial = false;
  state.cursor = null;
  state.partitions = [];
  state.query = { partition, mode: 'latest', offset: 0, count: state.query.count || 100, search: '' };
  if (!clusterState(clusterId).loaded) await loadTopics(clusterId);
  renderTree();
  renderMessagesView();
  await fetchMessages();
}

function renderMessagesView() {
  const { clusterId, topic } = state.view;
  const conn = connectionById(clusterId);
  const count = partitionCount(clusterId, topic);
  const favorite = findFavorite(clusterId, topic);
  const titleHtml = `<span class="title-text">${esc(topic)}</span>
    <button class="title-star${favorite ? ' is-fav' : ''}" data-action="toggle-favorite" data-topic="${esc(topic)}" title="${favorite ? '编辑收藏' : '收藏这个主题'}">${starIcon(!!favorite, 14)}</button>
    ${favorite ? `<span class="title-fav-desc">${esc(favorite.desc)}</span>` : ''}
    <span class="title-partitions">${count || 0} 个分区</span>`;
  setHeader(topic, '', `
    <button class="btn" data-action="topic-groups">消费组</button>
    <button class="btn" data-action="back-topics">返回主题</button>
    <button class="btn" data-action="topic-detail" data-topic="${esc(topic)}">主题详情</button>
    <button class="btn primary" data-action="produce">发送消息</button>
  `, { topic: true, titleHtml });

  const q = state.query;
  const partitions = Array.from({ length: count }, (_, index) => index);
  const partitionOptions = ['<option value="-1">全部分区</option>']
    .concat(partitions.map((id) => `<option value="${id}"${q.partition === id ? ' selected' : ''}>分区 ${id}</option>`))
    .join('');

  el('view-root').innerHTML = `<div class="view is-split" id="msg-view">
      <div class="toolbar">
        <select class="field" id="q-partition" style="width:120px">${partitionOptions}</select>
        <select class="field" id="q-mode" style="width:140px">
          <option value="latest"${q.mode === 'latest' ? ' selected' : ''}>最新 N 条</option>
          <option value="earliest"${q.mode === 'earliest' ? ' selected' : ''}>最早 N 条</option>
          <option value="offset"${q.mode === 'offset' ? ' selected' : ''}>从偏移量开始</option>
        </select>
        <span class="mini-field" id="offset-wrap" ${q.mode === 'offset' ? '' : 'hidden'}>
          <span class="mini-label">起始偏移</span>
          <input class="field num" id="q-offset" type="number" min="0" value="${q.offset}" />
        </span>
        <span class="mini-field">
          <span class="mini-label">数量</span>
          <input class="field num" id="q-count" type="number" min="1" max="10000" value="${q.count}" />
        </span>
        <div class="search-wrap">
          ${icon('search', 13)}
          <input class="field" id="q-search" placeholder="搜索消息内容…" value="${esc(q.search)}" />
        </div>
        <button class="btn primary small" data-action="load-messages" style="height:28px">查询</button>
      </div>
      <div class="info-line">
        <span>Topic: <span class="topic-name">${esc(topic)}</span></span>
        <span class="stat" id="msg-stats">${state.messages.length ? `共 ${state.messages.length} 条` : ''}</span>
        <span class="spacer"></span>
        <button class="btn small" data-action="load-more" id="btn-more" hidden>加载更多</button>
        <button class="link-action" data-action="copy-all">${icon('copy', 12)} 复制全部</button>
      </div>
      <div class="table-wrap" id="msg-table"></div>
      <div class="splitter-h" id="splitter-h" title="拖动调整高度"></div>
      <div class="detail-slot" id="detail-slot"></div>
    </div>`;

  el('q-mode').addEventListener('change', (event) => {
    state.query.mode = event.target.value;
    el('offset-wrap').hidden = state.query.mode !== 'offset';
  });
  el('q-partition').addEventListener('change', (event) => {
    state.query.partition = Number(event.target.value);
  });
  el('q-search').addEventListener('keydown', (event) => {
    if (event.key === 'Enter') loadMessages();
  });

  paintMessages();
}

function paintMessages() {
  const table = el('msg-table');
  if (!table) return;
  const rows = state.messages;
  const columns = [
    { label: '分区', width: 78, cls: 'mono', render: (item) => item.partition },
    { label: '偏移量', width: 112, cls: 'mono', render: (item) => item.offset },
    { label: '时间戳', width: 178, cls: 'mono', render: (item) => formatTime(item.timestamp) },
    {
      label: '键', width: 180, cls: 'mono',
      render: (item) => esc(item.key || ''),
      title: (item) => item.key || '',
    },
    {
      label: '值', width: 0, cls: 'mono',
      render: (item) => esc(item.value.length > 400 ? item.value.slice(0, 400) + '…' : item.value),
      title: (item) => item.value.slice(0, 400),
    },
    {
      label: '操作', width: 70, cls: 'actions',
      render: (item, index) => `<button class="link-action" data-action="copy-message" data-index="${index}" title="复制消息内容">${icon('copy', 12)}</button>`,
    },
  ];

  const searching = !!state.query.search;
  table.innerHTML = tableHtml('messages', columns, rows, {
    empty: searching ? '没有匹配的消息' : '暂无消息',
    emptyHint: searching
      ? `已扫描最近 ${state.lastScanned || 0} 条候选（不是全盘），可换关键字或增大数量`
      : '调整分区、数量或起始位置后重新查询',
    rowAttr: (item, index) => {
      const selected = state.selected && state.selected.key === `${item.partition}-${item.offset}`;
      return `class="selectable${selected ? ' is-selected' : ''}" data-action="select-message" data-index="${index}"`;
    },
  });

  paintDetail();
  paintStats();
}

function paintStats() {
  const stats = el('msg-stats');
  if (!stats) return;
  const more = el('btn-more');
  if (more) more.hidden = !state.messages.length || !state.cursor;
  if (!state.messages.length) {
    stats.textContent = '';
    stats.title = '';
    return;
  }
  const timings = state.lastTimings;
  const split = timings ? `（元数据 ${timings.listMs || 0} / 拉取 ${timings.fetchMs || 0}）` : '';
  const loaded = state.messages.length;
  const target = state.query.count || loaded;
  let summary;
  if (state.query.search) {
    summary = `在 ${state.lastScanned || loaded} 条候选中匹配 ${loaded} 条`;
  } else if (state.autoFilling || loaded < target) {
    summary = `已加载 ${loaded} / ${target}${state.autoFilling ? '（加载中…）' : ''}`;
  } else {
    summary = `共 ${loaded} 条`;
  }
  stats.innerHTML = `耗时 ${state.lastElapsed}ms <span class="stat">${split}</span> · ${summary}`
    + (state.partial ? ' <span class="warn">（部分结果）</span>' : '');
  if (timings) {
    const kb = Math.round((timings.bytes || 0) / 1024);
    const speed = timings.fetchMs > 0 ? Math.round(kb / (timings.fetchMs / 1000)) : 0;
    stats.title = `元数据 ${timings.listMs || 0}ms / 分配 ${timings.assignMs || 0}ms / 拉取 ${timings.fetchMs || 0}ms / 通道 ${state.lastLanes || 1} 路 / 轮询 ${timings.polls || 0} 次 / 传输 ${kb}KB（约 ${speed}KB/s）`;
  } else {
    stats.title = '';
  }
}

function paintDetail() {
  const slot = el('detail-slot');
  const view = el('msg-view');
  const splitter = el('splitter-h');
  if (!slot || !view) return;

  if (!state.selected) {
    slot.innerHTML = '';
    view.classList.remove('has-detail');
    if (splitter) splitter.hidden = true;
    return;
  }

  const item = state.selected.data;
  const pretty = prettyJson(item.value);
  const body = pretty ? highlightJson(pretty) : esc(item.value || '（空）');
  const copyIcon = icon('copy', 11);

  slot.innerHTML = `<div class="detail">
      <div class="detail-head">
        <span class="title">消息详情</span>
        <span class="meta">分区 ${item.partition} · 偏移量 ${item.offset} · ${formatTime(item.timestamp)}</span>
        <span class="spacer"></span>
        ${pretty ? '<span class="tag">JSON</span>' : ''}
        <button class="link-action" data-action="close-detail">关闭</button>
      </div>
      <div class="detail-body">
        <div class="kv">
          <div class="box">
            <button class="copy-btn" data-action="copy-key">${copyIcon} 复制</button>
            <div class="v">${esc(item.key || '（空）')}</div>
          </div>
        </div>
        <div class="kv fill">
          <div class="box">
            <button class="copy-btn" data-action="copy-value">${copyIcon} 复制</button>
            <div class="json-box"><pre>${body}</pre></div>
          </div>
        </div>
      </div>
    </div>`;

  view.classList.add('has-detail');
  view.style.setProperty('--detail-height', state.detailHeight + 'px');
  if (splitter) splitter.hidden = false;
}

// Each request stays near a second of transfer, so a 10000-message query is
// stitched together from several pages instead of one 40-second request that
// the host would time out.
const PAGE_SIZE = 1000;

async function fetchPage(size, append) {
  const { clusterId, topic } = state.view;
  const params = {
    ...paramsFor(clusterId),
    topic,
    partition: state.query.partition,
    count: size,
    search: state.query.search,
  };
  if (append && state.cursor) {
    params.mode = 'cursor';
    params.from = state.cursor;
  } else {
    params.mode = state.query.mode;
    params.offset = state.query.offset;
  }

  const result = await invoke('kafka/messages', params);
  if (append && state.cursor) {
    const seen = new Set(state.messages.map((item) => `${item.partition}-${item.offset}`));
    const extra = (result.messages || []).filter((item) => !seen.has(`${item.partition}-${item.offset}`));
    state.messages = state.messages.concat(extra);
  } else {
    state.messages = result.messages || [];
    state.selected = null;
  }
  state.cursor = result.next || null;
  state.lastElapsed = result.elapsedMs || 0;
  state.lastTimings = result.timings || null;
  state.lastLanes = result.lanes || 1;
  state.lastScanned = result.scanned || 0;
  state.partial = !!result.partial;
  return result;
}

async function fetchMessages(append = false) {
  if (!state.view.clusterId || !state.view.topic) return;
  if (append) {
    if (!state.cursor) return;
    setLoading(true);
    try {
      await fetchPage(Math.min(PAGE_SIZE, state.query.count - state.messages.length || PAGE_SIZE), true);
    } catch (error) {
      toast(error.message || '加载失败', 'error');
    } finally {
      setLoading(false);
    }
    if (state.view.name === 'messages') paintMessages();
    return;
  }

  const countInput = el('q-count');
  const offsetInput = el('q-offset');
  const searchInput = el('q-search');
  const requested = Number(countInput ? countInput.value : state.query.count) || 100;
  const count = Math.max(1, Math.min(MAX_MESSAGES, requested));
  if (requested > MAX_MESSAGES) {
    toast(`一次最多加载 ${MAX_MESSAGES} 条`, 'error');
    if (countInput) countInput.value = String(MAX_MESSAGES);
  }
  const offset = Number(offsetInput ? offsetInput.value : state.query.offset) || 0;
  const search = searchInput ? searchInput.value.trim() : state.query.search;
  state.query = { ...state.query, count, offset, search };
  state.cursor = null;
  state.fillCancelled = false;

  setLoading(true);
  try {
    await fetchPage(Math.min(count, PAGE_SIZE), false);
  } catch (error) {
    state.messages = [];
    state.partial = false;
    toast(error.message || '查询失败', 'error');
  } finally {
    setLoading(false);
  }
  if (state.view.name !== 'messages') return;
  paintMessages();
  autoFill();
}

// Keeps pulling pages until the requested count is reached or data runs out.
async function autoFill() {
  if (state.autoFilling) return;
  if (state.messages.length >= state.query.count) return;
  state.autoFilling = true;
  try {
    while (!state.fillCancelled
      && state.view.name === 'messages'
      && state.messages.length < state.query.count
      && state.cursor) {
      const before = state.messages.length;
      setLoading(true);
      try {
        await fetchPage(Math.min(PAGE_SIZE, state.query.count - before), true);
      } catch (error) {
        break;
      } finally {
        setLoading(false);
      }
      if (state.view.name !== 'messages') break;
      paintMessages();
      if (state.messages.length === before) break;
    }
  } finally {
    state.autoFilling = false;
    paintStats();
  }
}

async function loadMessages() {
  const mode = el('q-mode');
  if (mode) state.query.mode = mode.value;
  state.fillCancelled = true;
  state.cursor = null;
  await fetchMessages(false);
}

function renderTopicDetailView(clusterId, topic) {
  state.view = { name: 'detail', clusterId, topic };
  setHeader('主题详情', `${topic} · ${clusterLabel(clusterId)}`, `
    <button class="btn" data-action="back-topics">返回主题</button>
    <button class="btn primary" data-action="open-topic" data-topic="${esc(topic)}">查看消息</button>
  `);
  el('view-root').innerHTML = '<div class="empty"><strong>加载中…</strong></div>';

  invoke('kafka/topicDetail', { ...paramsFor(clusterId), topic }).then((detail) => {
    if (state.view.name !== 'detail' || state.view.topic !== topic) return;
    const partitions = detail.partitions || [];
    const total = partitions.reduce((sum, item) => sum + item.count, 0);
    const configRows = Object.entries(detail.configs || {}).sort(([a], [b]) => a.localeCompare(b));

    const columns = [
      { label: '分区', width: 76, cls: 'mono', render: (p) => p.id },
      { label: 'Leader', width: 84, cls: 'mono', render: (p) => p.leader },
      { label: '副本', width: 150, cls: 'mono', render: (p) => (p.replicas || []).join(',') },
      { label: 'ISR', width: 150, cls: 'mono', render: (p) => (p.isr || []).join(',') },
      { label: '起始偏移', width: 118, cls: 'right mono', render: (p) => p.start.toLocaleString() },
      { label: '结束偏移', width: 118, cls: 'right mono', render: (p) => p.end.toLocaleString() },
      { label: '消息数', width: 110, cls: 'right mono', render: (p) => p.count.toLocaleString() },
    ];
    const configColumns = [
      { label: '配置项', width: 280, cls: 'mono', render: (row) => esc(row.key) },
      { label: '值', width: 0, cls: 'mono', render: (row) => esc(row.value) },
    ];

    el('view-root').innerHTML = `<div class="view" style="display:grid;gap:12px;align-content:start">
      <div class="stat-row">
        <div class="stat-card"><div class="k">分区数</div><div class="v">${partitions.length}</div></div>
        <div class="stat-card"><div class="k">消息总数</div><div class="v">${total.toLocaleString()}</div></div>
        <div class="stat-card"><div class="k">副本数</div><div class="v">${partitions[0] ? partitions[0].replicas.length : 0}</div></div>
        <div class="stat-card"><div class="k">Leader 分布</div><div class="v">${new Set(partitions.map((p) => p.leader)).size} Broker</div></div>
      </div>
      <div class="table-wrap" style="max-height:46vh">${tableHtml('partitions', columns, partitions, { empty: '没有分区信息' })}</div>
      ${configRows.length ? `<div class="table-wrap" style="max-height:32vh">${tableHtml('configs', configColumns, configRows.map(([key, value]) => ({ key, value })), { empty: '没有配置项' })}</div>` : ''}
    </div>`;
  }).catch((error) => {
    el('view-root').innerHTML = `<div class="empty"><strong>加载失败</strong><span>${esc(error.message)}</span></div>`;
  });
}

async function renderTopicGroups(clusterId, topic) {
  state.view = { name: 'groups', clusterId, topic };
  setHeader('消费组', `${topic} · ${clusterLabel(clusterId)}`, `
    <button class="btn" data-action="topic-groups">刷新</button>
    <button class="btn" data-action="open-topic" data-topic="${esc(topic)}">返回消息</button>
  `);
  el('view-root').innerHTML = '<div class="empty"><strong>正在查询订阅该主题的消费组…</strong><span>Kafka 没有反查接口，需要逐个消费组查询提交位点</span></div>';
  setLoading(true);
  try {
    const result = await invoke('kafka/topicGroups', { ...paramsFor(clusterId), topic });
    state.groups = result.groups || [];
    state.groupsTruncated = !!result.truncated;

    const columns = [
      { label: '消费组', width: 0, render: (row) => esc(row.group), title: (row) => row.group },
      { label: '状态', width: 110, render: (row) => `<span class="tag ${row.state === 'Stable' ? '' : 'gray'}">${esc(row.state || '-')}</span>` },
      { label: '成员', width: 80, cls: 'right mono', render: (row) => row.members },
      { label: '分区', width: 80, cls: 'right mono', render: (row) => row.partitions },
      { label: '总 Lag', width: 110, cls: 'right mono', render: (row) => row.lag.toLocaleString() },
      {
        label: '操作', width: 120, cls: 'actions',
        // Address the row by index: group names are arbitrary strings and
        // anything written into an attribute comes back decoded through
        // dataset, so a crafted name would round-trip into the modal title.
        render: (_row, index) => `<button class="link-action" data-action="group-lag" data-index="${index}">查看 Lag</button>`,
      },
    ];

    el('view-root').innerHTML = `<div class="view" style="display:grid;grid-template-rows:minmax(0,1fr);gap:8px;overflow:hidden;padding-top:10px">
      <div class="table-wrap">${tableHtml('groups', columns, state.groups, {
        empty: '没有消费组提交过该主题的位点',
        emptyHint: '说明当前没有消费者订阅这个主题',
      })}</div>
    </div>`;
    if (state.groupsTruncated) toast('消费组超过 300 个，仅检查了前 300 个', 'error');
  } catch (error) {
    el('view-root').innerHTML = `<div class="empty"><strong>加载失败</strong><span>${esc(error.message)}</span></div>`;
  } finally {
    setLoading(false);
  }
}

async function showGroupLag(group) {
  const { clusterId, topic } = state.view;
  setLoading(true);
  try {
    const result = await invoke('kafka/groupDetail', { ...paramsFor(clusterId), group, topic });
    const columns = [
      { label: '分区', width: 80, cls: 'mono', render: (row) => row.partition },
      { label: '已提交', width: 130, cls: 'right mono', render: (row) => row.committed.toLocaleString() },
      { label: '最新', width: 130, cls: 'right mono', render: (row) => row.end.toLocaleString() },
      { label: 'Lag', width: 0, cls: 'right mono', render: (row) => row.lag.toLocaleString() },
    ];
    openModal(`消费组 ${group} · 总 Lag ${result.totalLag.toLocaleString()}`, `
      <div class="table-wrap" style="max-height:52vh">${tableHtml('lag', columns, result.rows || [], { empty: '没有提交记录' })}</div>
    `, [{ label: '关闭', action: closeModal }]);
  } catch (error) {
    toast(error.message || '查询失败', 'error');
  } finally {
    setLoading(false);
  }
}

/* ------------------------------------------------------------------ modal */

function openModal(title, bodyHtml, buttons) {
  // Every call site passes plain text, so escape here instead of relying on
  // each caller. The workbench CSP allows inline handlers, which means one
  // unescaped string (a consumer-group name, for example) is enough for a
  // crafted value to run script and reach kafka/deleteTopic over RPC.
  const safeTitle = esc(title);
  const root = el('modal-root');
  root.innerHTML = `<div class="modal-backdrop" data-action="close-modal">
      <div class="modal" data-role="panel">
        <div class="modal-head"><span>${safeTitle}</span><span class="spacer"></span>
          <button class="icon-btn" data-action="close-modal">✕</button></div>
        <div class="modal-body">${bodyHtml}</div>
        <div class="modal-foot"><span class="hint"></span><span class="spacer"></span>
          ${(buttons || []).map((button, index) => `<button class="btn ${button.variant || ''}" data-modal-button="${index}">${button.label}</button>`).join('')}
        </div>
      </div>
    </div>`;

  (buttons || []).forEach((button, index) => {
    const node = root.querySelector(`[data-modal-button="${index}"]`);
    if (node) node.addEventListener('click', () => button.action());
  });
  const panel = root.querySelector('[data-role="panel"]');
  panel.addEventListener('click', (event) => event.stopPropagation());
  // The panel stops propagation, so the header close button needs its own handler.
  root.querySelectorAll('[data-action="close-modal"]').forEach((node) => {
    node.addEventListener('click', (event) => {
      event.stopPropagation();
      closeModal();
    });
  });
  const first = panel.querySelector('input, textarea');
  if (first) setTimeout(() => first.focus(), 30);
}

function closeModal() {
  el('modal-root').innerHTML = '';
}

function createTopicModal() {
  const clusterId = state.view.clusterId || state.activeId;
  openModal('创建主题', `
    <label>主题名称<input class="field" id="m-topic" placeholder="例如 pe-trade-order-topic" /></label>
    <label>分区数<input class="field num" id="m-partitions" type="number" min="1" value="3" style="width:100px" /></label>
    <label>副本数<input class="field num" id="m-replication" type="number" min="1" value="1" style="width:100px" /></label>
  `, [
    { label: '取消', action: closeModal },
    {
      label: '创建', variant: 'primary', action: async () => {
        const topic = el('m-topic').value.trim();
        if (!topic) return toast('请填写主题名称', 'error');
        setLoading(true);
        try {
          await invoke('kafka/createTopic', {
            ...paramsFor(clusterId),
            topic,
            partitions: Number(el('m-partitions').value) || 1,
            replication: Number(el('m-replication').value) || 1,
          });
          closeModal();
          toast('主题已创建');
          await loadTopics(clusterId, true);
          renderTopicsView(clusterId);
        } catch (error) {
          toast(error.message || '创建失败', 'error');
        } finally {
          setLoading(false);
        }
      },
    },
  ]);
}

function deleteTopicModal(topic) {
  const clusterId = state.view.clusterId || state.activeId;
  openModal('删除主题', `<div>确认删除主题 <strong>${esc(topic)}</strong>？该操作不可恢复。</div>`, [
    { label: '取消', action: closeModal },
    {
      label: '删除', variant: 'danger', action: async () => {
        setLoading(true);
        try {
          await invoke('kafka/deleteTopic', { ...paramsFor(clusterId), topic });
          closeModal();
          toast('主题已删除');
          await loadTopics(clusterId, true);
          renderTopicsView(clusterId);
        } catch (error) {
          toast(error.message || '删除失败', 'error');
        } finally {
          setLoading(false);
        }
      },
    },
  ]);
}

function produceModal() {
  const { clusterId, topic } = state.view;
  const count = partitionCount(clusterId, topic);
  openModal('发送消息', `
    <label>目标主题<input class="field" id="p-topic" value="${esc(topic)}" /></label>
    <label>分区
      <select class="field" id="p-partition">
        <option value="-1">自动（按 Key 分配）</option>
        ${Array.from({ length: count }, (_, index) => `<option value="${index}">${index}</option>`).join('')}
      </select>
    </label>
    <label>消息键（可选）<input class="field" id="p-key" placeholder="可选" /></label>
    <label>消息内容
      <textarea class="field" id="p-value" placeholder='{"key": "value"}'></textarea>
    </label>
  `, [
    {
      label: '格式化 JSON', action: () => {
        const area = el('p-value');
        const pretty = prettyJson(area.value);
        if (pretty) area.value = pretty;
        else toast('内容不是合法 JSON', 'error');
      },
    },
    { label: '取消', action: closeModal },
    {
      label: '发送', variant: 'primary', action: async () => {
        const target = el('p-topic').value.trim();
        if (!target) return toast('请填写目标主题', 'error');
        setLoading(true);
        try {
          const result = await invoke('kafka/produce', {
            ...paramsFor(clusterId),
            topic: target,
            partition: Number(el('p-partition').value),
            key: el('p-key').value,
            value: el('p-value').value,
          });
          closeModal();
          toast(`已发送到分区 ${result.partition}，偏移量 ${result.offset}`);
        } catch (error) {
          toast(error.message || '发送失败', 'error');
        } finally {
          setLoading(false);
        }
      },
    },
  ]);
}

/* ------------------------------------------------------------------ layout */

let dragging = null;

function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value));
}

document.addEventListener('pointerdown', (event) => {
  const handle = event.target.closest('.col-resizer');
  if (handle) {
    const table = handle.closest('table');
    const widths = [...table.querySelectorAll('thead th')].map((th) => Math.round(th.getBoundingClientRect().width));
    applyColumnWidths(table, widths);
    dragging = {
      kind: 'column',
      table,
      tableId: table.dataset.table,
      index: Number(handle.dataset.col),
      startX: event.clientX,
      widths,
      handle,
    };
    handle.classList.add('is-active');
    document.body.classList.add('is-resizing');
    event.preventDefault();
    event.stopPropagation();
    return;
  }

  if (event.target.closest('#splitter-v')) {
    dragging = { kind: 'sidebar', startX: event.clientX, startWidth: state.sidebarWidth };
    el('splitter-v').classList.add('is-active');
    document.body.classList.add('is-resizing');
    event.preventDefault();
    return;
  }

  if (event.target.closest('#splitter-h')) {
    dragging = { kind: 'detail', startY: event.clientY, startHeight: state.detailHeight };
    el('splitter-h').classList.add('is-active');
    document.body.classList.add('is-resizing-v');
    event.preventDefault();
  }
});

document.addEventListener('pointermove', (event) => {
  if (!dragging) return;

  if (dragging.kind === 'column') {
    const delta = event.clientX - dragging.startX;
    const widths = dragging.widths.slice();
    widths[dragging.index] = Math.max(56, widths[dragging.index] + delta);
    applyColumnWidths(dragging.table, widths);
    state.colWidths[dragging.tableId] = widths;
    return;
  }

  if (dragging.kind === 'sidebar') {
    const width = clamp(dragging.startWidth + (event.clientX - dragging.startX), 190, 460);
    state.sidebarWidth = width;
    document.documentElement.style.setProperty('--sidebar-width', width + 'px');
    return;
  }

  if (dragging.kind === 'detail') {
    const max = Math.round(window.innerHeight * 0.7);
    const height = clamp(dragging.startHeight - (event.clientY - dragging.startY), 140, max);
    state.detailHeight = height;
    const view = el('msg-view');
    if (view) view.style.setProperty('--detail-height', height + 'px');
  }
});

document.addEventListener('pointerup', () => {
  if (!dragging) return;
  if (dragging.handle) dragging.handle.classList.remove('is-active');
  const splitterV = el('splitter-v');
  const splitterH = el('splitter-h');
  if (splitterV) splitterV.classList.remove('is-active');
  if (splitterH) splitterH.classList.remove('is-active');
  document.body.classList.remove('is-resizing', 'is-resizing-v');
  const changed = dragging.kind !== null;
  dragging = null;
  if (changed) saveLayout();
});

let layoutTimer = null;
function saveLayout() {
  clearTimeout(layoutTimer);
  layoutTimer = setTimeout(() => {
    if (!dbx.storage) return;
    const layout = {
      colWidths: state.colWidths,
      sidebarWidth: state.sidebarWidth,
      detailHeight: state.detailHeight,
    };
    lsSet('km:layout', layout);
    dbx.storage.set('layout', layout).catch(() => {});
  }, 400);
}

/* ------------------------------------------------------------------ events */

document.addEventListener('click', async (event) => {
  if (dragging) return;
  const target = event.target.closest('[data-action]');
  if (!target) return;
  const action = target.dataset.action;

  switch (action) {
    case 'toggle-favorite': {
      event.stopPropagation();
      const topic = target.dataset.topic || state.view.topic;
      if (!topic) return;
      const clusterId = state.view.clusterId || state.activeId;
      // Already favorited: one click removes it. Not favorited: ask for a note.
      if (findFavorite(clusterId, topic)) {
        removeFavorite(clusterId, topic);
        toast('已取消收藏');
      } else {
        favoriteModal(clusterId, topic);
      }
      break;
    }
    case 'open-fav': {
      // The list is already scoped to the current cluster, so always open
      // against it instead of a possibly stale stored connection id.
      await openMessages(state.activeId, target.dataset.topic, -1);
      break;
    }
    case 'open-topic':
      await openMessages(state.activeId, target.dataset.topic, -1);
      break;
    case 'back-topics':
      state.topicFilter = '';
      renderTopicsView(state.view.clusterId || state.activeId);
      renderTree();
      break;
    case 'refresh-topics':
      await loadTopics(state.view.clusterId || state.activeId, true);
      renderTopicsView(state.view.clusterId || state.activeId);
      break;
    case 'create-topic':
      createTopicModal();
      break;
    case 'topic-detail':
      renderTopicDetailView(state.view.clusterId || state.activeId, target.dataset.topic);
      break;
    case 'delete-topic':
      deleteTopicModal(target.dataset.topic);
      break;
    case 'load-messages':
      await loadMessages();
      break;
    case 'topic-groups':
      await renderTopicGroups(state.view.clusterId || state.activeId, state.view.topic || target.dataset.topic);
      break;
    case 'group-lag': {
      const index = Number(target.dataset.index);
      const row = state.groups[index];
      if (!row) return;
      await showGroupLag(row.group);
      break;
    }
    case 'select-message': {
      const index = Number(target.dataset.index);
      const item = state.messages[index];
      if (!item) return;
      state.selected = { key: `${item.partition}-${item.offset}`, data: item };
      paintMessages();
      if (item.truncated) {
        try {
          const result = await invoke('kafka/message', {
            ...paramsFor(state.view.clusterId),
            topic: state.view.topic,
            partition: item.partition,
            offset: item.offset,
          });
          if (result.message && state.selected && state.selected.key === `${item.partition}-${item.offset}`) {
            state.selected = { key: `${item.partition}-${item.offset}`, data: result.message };
            paintMessages();
          }
        } catch (error) {
          /* keep the preview */
        }
      }
      break;
    }
    case 'close-detail':
      state.selected = null;
      paintMessages();
      break;
    case 'copy-message': {
      event.stopPropagation();
      const item = state.messages[Number(target.dataset.index)];
      if (item) {
        await dbx.copy(item.value || '');
        toast('已复制消息内容');
      }
      break;
    }
    case 'copy-key':
      event.stopPropagation();
      if (state.selected) {
        await dbx.copy(state.selected.data.key || '');
        toast('已复制键');
      }
      break;
    case 'copy-value':
      event.stopPropagation();
      if (state.selected) {
        await dbx.copy(state.selected.data.value || '');
        toast('已复制值');
      }
      break;
    case 'copy-headers':
      event.stopPropagation();
      if (state.selected && state.selected.data.headers) {
        const text = Object.entries(state.selected.data.headers).map(([key, value]) => `${key}=${value}`).join('\n');
        await dbx.copy(text);
        toast('已复制 Headers');
      }
      break;
    case 'load-more':
      await fetchMessages(true);
      break;
    case 'copy-all': {
      const payload = state.messages.map((item) => ({
        partition: item.partition,
        offset: item.offset,
        timestamp: item.timestamp,
        key: item.key,
        value: item.value,
      }));
      if (!payload.length) return toast('没有可复制的消息', 'error');
      await dbx.copy(JSON.stringify(payload, null, 2));
      toast(`已复制 ${payload.length} 条消息`);
      break;
    }
    case 'produce':
      produceModal();
      break;
    case 'close-modal':
      closeModal();
      break;
    default:
      break;
  }
});

el('tree-search').addEventListener('input', (event) => {
  state.filter = event.target.value;
  renderTree();
});

el('btn-favorites').addEventListener('click', () => {
  state.favCollapsed = !state.favCollapsed;
  renderFavorites();
});

el('btn-reload').addEventListener('click', async () => {
  if (!state.activeId) return;
  await loadTopics(state.activeId, true);
  if (state.view.name === 'topics') renderTopicsView(state.activeId);
});

/* ------------------------------------------------------------------ boot */

(async function boot() {
  await dbx.ready;
  const theme = dbx.theme || {};
  document.documentElement.dataset.appearance = theme.appearance || 'light';
  window.addEventListener('dbx-plugin-env', (event) => {
    const next = event.detail || {};
    if (next.theme) document.documentElement.dataset.appearance = next.theme.appearance || 'light';
  });

  // Synchronous first: the storage RPC would otherwise delay the first paint.
  const cachedLayout = lsGet('km:layout');
  if (cachedLayout && typeof cachedLayout === 'object') {
    state.colWidths = cachedLayout.colWidths || {};
    state.sidebarWidth = cachedLayout.sidebarWidth || state.sidebarWidth;
    state.detailHeight = cachedLayout.detailHeight || state.detailHeight;
    document.documentElement.style.setProperty('--sidebar-width', state.sidebarWidth + 'px');
  }

  // Reconcile from plugin storage in the background instead of blocking paint.
  if (dbx.storage) {
    dbx.storage.get('layout').then((saved) => {
      if (saved && typeof saved === 'object') {
        state.colWidths = saved.colWidths || state.colWidths;
        state.sidebarWidth = saved.sidebarWidth || state.sidebarWidth;
        state.detailHeight = saved.detailHeight || state.detailHeight;
        document.documentElement.style.setProperty('--sidebar-width', state.sidebarWidth + 'px');
      }
    }).catch(() => {});
  }

  // Paint straight from the local cache: switching DBX tabs rebuilds the
  // workbench, and waiting for storage + connections + topics before showing
  // anything was what made switching feel stuck.
  const cachedId = contextConnectionId(dbx.context) || '';
  if (cachedId) {
    state.activeId = cachedId;
    const cachedFavorites = lsGet('km:favorites');
    if (cachedFavorites && Array.isArray(cachedFavorites.items)) state.favorites = cachedFavorites.items;
    const cachedTopics = lsGet(`km:topics:${cachedId}`);
    if (cachedTopics && Array.isArray(cachedTopics.topics) && cachedTopics.topics.length) {
      const entry = clusterState(cachedId);
      entry.topics = cachedTopics.topics;
      entry.loaded = true;
    }
    renderFavorites();
    renderTree();
    renderTopicsView(cachedId);
  }

  loadFavorites().then(() => {
    renderFavorites();
    renderTree();
  });

  if (dbx.onContext) {
    dbx.onContext(async (context) => {
      const id = contextConnectionId(context);
      if (!id || id === state.activeId) return;
      // A context update can name a connection that the list API never
      // returned, so register it instead of ignoring the switch.
      state.activeId = id;
      if (!state.connections.some((conn) => conn.id === id)) {
        state.connections.push({
          id,
          name: context.connectionName || context.name || id,
          host: context.host || '',
          port: context.port || 9092,
          type: 'kafka',
          config: context.config || {},
        });
      }
      await loadTopics(id);
      renderTopicsView(id);
      renderTree();
    });
  }

  await loadConnections();
  renderTree();

  if (state.activeId) {
    // Force: whatever was painted above came from the local cache.
    await loadTopics(state.activeId, true);
    renderTopicsView(state.activeId);
    renderTree();
  } else {
    el('view-root').innerHTML = '<div class="empty"><strong>还没有 Kafka 连接</strong><span>先在 DBX 里新建一个 Kafka（Kafka Manager）连接</span></div>';
  }
})();
