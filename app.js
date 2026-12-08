(function () {
  'use strict';

  /* ================= 基础工具 ================= */

  const $ = (id) => document.getElementById(id);
  const SMALL_LIMIT = 200 * 1024 * 1024; // 200MB 以下走内存流（有进度、可校验）
  const CRC_TABLE = (() => {
    const t = new Uint32Array(256);
    for (let n = 0; n < 256; n++) {
      let c = n;
      for (let k = 0; k < 8; k++) c = (c & 1) ? (0xEDB88320 ^ (c >>> 1)) : (c >>> 1);
      t[n] = c >>> 0;
    }
    return t;
  })();

  const S = {
    id: '', name: '', device: '', token: '',
    target: 'all', users: [],
    wsOpen: false, retry: 0,
    seen: new Set()
  };
  const ownCards = new Map();   // cid -> {foot, el}
  const fileCards = new Map();  // fileId -> refs
  const pendingFiles = new Map(); // fileId -> File
  const textCache = new Map();  // textId -> string

  function uid() { return Math.random().toString(36).slice(2, 10) + Math.random().toString(36).slice(2, 6); }

  function fmtBytes(n) {
    if (!n || n < 0) return '0 B';
    const u = ['B', 'KB', 'MB', 'GB', 'TB'];
    let i = 0, v = n;
    while (v >= 1024 && i < u.length - 1) { v /= 1024; i++; }
    return (i === 0 ? v : v.toFixed(v >= 100 ? 0 : 1)) + ' ' + u[i];
  }

  function fmtTime(ts) {
    const d = new Date(ts || Date.now());
    const p = (x) => String(x).padStart(2, '0');
    return p(d.getHours()) + ':' + p(d.getMinutes());
  }

  let toastTimer = null;
  function toast(msg, ms) {
    const t = $('toast');
    t.textContent = msg;
    t.classList.remove('hidden');
    clearTimeout(toastTimer);
    toastTimer = setTimeout(() => t.classList.add('hidden'), ms || 2200);
  }

  let audioCtx = null;
  function beep() {
    try {
      audioCtx = audioCtx || new (window.AudioContext || window.webkitAudioContext)();
      const o = audioCtx.createOscillator();
      const g = audioCtx.createGain();
      o.frequency.value = 720;
      g.gain.value = 0.05;
      o.connect(g); g.connect(audioCtx.destination);
      o.start();
      setTimeout(() => { try { o.stop(); } catch (e) {} }, 120);
    } catch (e) { /* 无音频环境忽略 */ }
  }

  const baseTitle = document.title;
  let flashTimer = null, flashing = false;
  function notifyUnread() {
    if (!document.hidden) return;
    beep();
    if (flashTimer) return;
    flashTimer = setInterval(() => {
      flashing = !flashing;
      document.title = flashing ? '【新消息】' + baseTitle : baseTitle;
    }, 900);
  }
  document.addEventListener('visibilitychange', () => {
    if (!document.hidden) {
      clearInterval(flashTimer);
      flashTimer = null;
      document.title = baseTitle;
    }
  });

  function copyText(text) {
    return new Promise((resolve) => {
      const fallback = () => {
        try {
          const ta = document.createElement('textarea');
          ta.value = text;
          ta.style.position = 'fixed';
          ta.style.left = '-9999px';
          ta.style.top = '0';
          document.body.appendChild(ta);
          ta.focus();
          ta.select();
          const ok = document.execCommand('copy');
          ta.remove();
          resolve(ok);
        } catch (e) { resolve(false); }
      };
      if (navigator.clipboard && window.isSecureContext) {
        navigator.clipboard.writeText(text).then(() => resolve(true), fallback);
      } else {
        fallback();
      }
    });
  }

  function api(path, opts) {
    opts = opts || {};
    const h = Object.assign({}, opts.headers || {});
    if (S.token) h['X-Session'] = S.token;
    opts.headers = h;
    return fetch(path, opts);
  }

  function wsSend(obj) {
    if (!S.ws || S.ws.readyState !== 1) { toast('连接已断开，正在重连…'); return false; }
    S.ws.send(JSON.stringify(obj));
    return true;
  }

  /* ================= 连接 ================= */

  function setConn(mode) {
    const dot = $('connDot'), txt = $('connText');
    if (mode === 'on') { dot.classList.remove('off'); txt.textContent = '已连接'; }
    else if (mode === 'off') { dot.classList.add('off'); txt.textContent = '连接已断开'; }
    else { dot.classList.add('off'); txt.textContent = '连接中…'; }
  }

  function connect() {
    const proto = location.protocol === 'https:' ? 'wss' : 'ws';
    const ws = new WebSocket(proto + '://' + location.host + '/ws');
    S.ws = ws;
    setConn('connecting');
    ws.onopen = () => { S.retry = 0; };
    ws.onmessage = (ev) => {
      let m;
      try { m = JSON.parse(ev.data); } catch (e) { return; }
      handle(m);
    };
    ws.onclose = () => {
      S.wsOpen = false;
      setConn('off');
      updateSendState();
      const d = Math.min(30000, 1000 * Math.pow(2, Math.min(5, S.retry++)));
      setTimeout(connect, d);
    };
    ws.onerror = () => { try { ws.close(); } catch (e) {} };
  }

  function handle(m) {
    switch (m.t) {
      case 'welcome':
        S.id = m.from; S.name = m.fromName; S.device = m.device; S.token = m.token;
        S.wsOpen = true;
        setConn('on');
        updateSendState();
        break;
      case 'users':
        S.users = m.users || [];
        renderMembers();
        break;
      case 'renamed':
        S.name = m.fromName;
        break;
      case 'chat':
        if (m.from === S.id && m.cid && S.seen.has(m.cid)) { markReceipt(m.cid, 'sent'); break; }
        appendChat(m);
        if (m.from !== S.id) notifyUnread();
        break;
      case 'longtext':
        if (m.from === S.id && m.cid && S.seen.has(m.cid)) { markReceipt(m.cid, 'sent'); break; }
        appendLong(m);
        if (m.from !== S.id) notifyUnread();
        break;
      case 'file':
        if (m.from === S.id) break;
        appendFile(m);
        if (m.from !== S.id) notifyUnread();
        break;
      case 'receipt':
        markReceipt(m.cid, m.state, m.reason);
        break;
      case 'pushreq':
        onPushReq(m);
        break;
      case 'fileevent':
        onFileEvent(m);
        break;
      default:
        break;
    }
  }

  /* ================= 成员 ================= */

  function renderMembers() {
    const list = $('mlist');
    list.innerHTML = '';
    const others = S.users.filter((u) => u.id !== S.id);

    if (S.target !== 'all' && !others.some((u) => u.id === S.target)) {
      S.target = 'all';
      toast('对方已离线，已切换回大厅');
    }

    list.appendChild(memberRow({
      id: 'all', name: '大厅所有人', device: '广播'
    }, S.target === 'all'));

    others.forEach((u) => list.appendChild(memberRow(u, S.target === u.id)));
    $('mcount').textContent = String(others.length);

    const chip = $('targetChip');
    if (S.target === 'all') chip.textContent = '发送到：大厅所有人';
    else {
      const t = others.find((u) => u.id === S.target);
      chip.textContent = '私聊：' + (t ? t.name : '已离线');
    }
  }

  function memberRow(u, active) {
    const row = document.createElement('div');
    row.className = 'mitem' + (active ? ' active' : '');
    const av = document.createElement('div');
    av.className = 'mav';
    av.textContent = u.id === 'all' ? '📢' : (u.name || '?').trim().charAt(0);
    const nm = document.createElement('div');
    nm.className = 'mname';
    nm.textContent = u.name;
    const dv = document.createElement('div');
    dv.className = 'mdev';
    dv.textContent = u.id === 'all' ? '' : (u.device || '');
    row.append(av, nm, dv);
    row.addEventListener('click', () => setTarget(u.id, u.name));
    return row;
  }

  function setTarget(id, name) {
    S.target = id;
    renderMembers();
    closeModal();
    $('members').classList.remove('open');
    if (id !== 'all') toast('已选择私聊对象：' + name);
  }

  $('targetChip').addEventListener('click', showTargetSheet);
  $('btnMembers').addEventListener('click', () => $('members').classList.toggle('open'));

  function showTargetSheet() {
    const sheet = $('sheet');
    sheet.innerHTML = '';
    const h = document.createElement('h3');
    h.textContent = '选择发送对象';
    sheet.appendChild(h);
    const wrap = document.createElement('div');
    wrap.appendChild(memberRow({ id: 'all', name: '大厅所有人', device: '广播' }, S.target === 'all'));
    S.users.filter((u) => u.id !== S.id).forEach((u) => {
      wrap.appendChild(memberRow(u, S.target === u.id));
    });
    sheet.appendChild(wrap);
    const row = document.createElement('div');
    row.className = 'row';
    const btn = document.createElement('button');
    btn.className = 'cancel';
    btn.textContent = '关闭';
    btn.addEventListener('click', closeModal);
    row.appendChild(btn);
    sheet.appendChild(row);
    openModal();
  }

  /* ================= 弹层 ================= */

  function openModal() { $('modal').classList.remove('hidden'); }
  function closeModal() { $('modal').classList.add('hidden'); }
  $('modal').addEventListener('click', (e) => { if (e.target === $('modal')) closeModal(); });
  document.addEventListener('keydown', (e) => { if (e.key === 'Escape') closeModal(); });

  function showTextModal(title, text) {
    const sheet = $('sheet');
    sheet.innerHTML = '';
    const h = document.createElement('h3');
    h.textContent = title;
    const pre = document.createElement('div');
    pre.className = 'pre';
    pre.textContent = text;
    const row = document.createElement('div');
    row.className = 'row';
    const copy = document.createElement('button');
    copy.className = 'ok';
    copy.textContent = '复制全文';
    copy.addEventListener('click', async () => {
      const ok = await copyText(text);
      toast(ok ? '已复制到剪贴板' : '复制失败，请长按选中后复制');
    });
    const close = document.createElement('button');
    close.className = 'cancel';
    close.textContent = '关闭';
    close.addEventListener('click', closeModal);
    row.append(copy, close);
    sheet.append(h, pre, row);
    openModal();
  }

  /* ================= 消息渲染 ================= */

  function bubble(m, opts) {
    const self = m.from === S.id;
    const priv = m.to && m.to !== 'all';
    const row = document.createElement('div');
    row.className = 'msg' + (self ? ' self' : '') + (priv ? ' priv' : '');
    const av = document.createElement('div');
    av.className = 'avatar';
    av.textContent = (m.fromName || '?').trim().charAt(0) || '?';
    const col = document.createElement('div');
    col.className = 'col';
    const meta = document.createElement('div');
    meta.className = 'meta';
    const who = document.createElement('span');
    who.className = 'who';
    who.textContent = m.fromName || '';
    meta.appendChild(who);
    if (priv) {
      const b = document.createElement('span');
      b.className = 'badge';
      b.textContent = '私聊';
      meta.appendChild(b);
    }
    const tm = document.createElement('span');
    tm.className = 'time';
    tm.textContent = fmtTime(m.ts);
    meta.appendChild(tm);
    const body = document.createElement('div');
    body.className = 'body';
    col.append(meta, body);
    row.append(av, col);
    return { row: row, col: col, body: body };
  }

  function nearBottom() {
    const el = $('msgs');
    return el.scrollHeight - el.scrollTop - el.clientHeight < 120;
  }

  function append(el) {
    const box = $('msgs');
    const stick = nearBottom();
    box.appendChild(el);
    if (box.children.length > 300) box.removeChild(box.firstChild);
    if (stick) box.scrollTop = box.scrollHeight;
  }

  function appendChat(m) {
    const b = bubble(m, {});
    b.body.textContent = m.body || '';
    append(b.row);
  }

  function addOwnChat(cid, text) {
    const m = { from: S.id, fromName: S.name, ts: Date.now(), to: S.target };
    const b = bubble(m, {});
    b.body.textContent = text;
    const foot = document.createElement('div');
    foot.className = 'footnote';
    foot.textContent = '发送中…';
    b.col.appendChild(foot);
    append(b.row);
    ownCards.set(cid, { foot: foot, el: b.row });
  }

  function markReceipt(cid, state, reason) {
    const rec = ownCards.get(cid);
    if (!rec) return;
    const f = rec.foot;
    f.classList.toggle('bad', state !== 'sent');
    if (state === 'sent') f.textContent = '已送达';
    else if (state === 'offline') f.textContent = '对方已离线，未送达';
    else f.textContent = reason || '发送失败';
  }

  function appendLong(m) {
    const b = bubble(m, {});
    const card = document.createElement('div');
    card.className = 'lcard';
    const head = document.createElement('div');
    head.className = 'lhead';
    head.textContent = '📄 长文本 · ' + fmtBytes(m.size || 0);
    const prev = document.createElement('div');
    prev.className = 'lprev';
    prev.textContent = (m.preview || '') + (m.size > 120 ? '…' : '');
    const acts = document.createElement('div');
    acts.className = 'lactions';
    const bc = document.createElement('button');
    bc.className = 'lbtn';
    bc.textContent = '复制全文';
    bc.addEventListener('click', () => copyLong(m.textId, bc));
    const bv = document.createElement('button');
    bv.className = 'lbtn';
    bv.textContent = '查看全文';
    bv.addEventListener('click', () => viewLong(m.textId));
    acts.append(bc, bv);
    card.append(head, prev, acts);
    b.body.appendChild(card);
    append(b.row);
  }

  function addOwnLong(textId, preview, size) {
    const m = { from: S.id, fromName: S.name, ts: Date.now(), to: S.target };
    const b = bubble(m, {});
    const card = document.createElement('div');
    card.className = 'lcard';
    const head = document.createElement('div');
    head.className = 'lhead';
    head.textContent = '📄 长文本 · ' + fmtBytes(size);
    const prev = document.createElement('div');
    prev.className = 'lprev';
    prev.textContent = preview + (size > 120 ? '…' : '');
    const acts = document.createElement('div');
    acts.className = 'lactions';
    const bc = document.createElement('button');
    bc.className = 'lbtn';
    bc.textContent = '复制全文';
    bc.addEventListener('click', () => copyLong(textId, bc));
    const bv = document.createElement('button');
    bv.className = 'lbtn';
    bv.textContent = '查看全文';
    bv.addEventListener('click', () => viewLong(textId));
    acts.append(bc, bv);
    card.append(head, prev, acts);
    b.body.appendChild(card);
    append(b.row);
  }

  async function fetchText(id) {
    if (textCache.has(id)) return textCache.get(id);
    const r = await api('/text?id=' + encodeURIComponent(id));
    if (!r.ok) throw new Error('HTTP ' + r.status);
    const t = await r.text();
    textCache.set(id, t);
    return t;
  }

  async function copyLong(id, btn) {
    const old = btn.textContent;
    btn.textContent = '读取中…';
    try {
      const t = await fetchText(id);
      const ok = await copyText(t);
      btn.textContent = ok ? '已复制' : '复制失败';
      if (!ok) showTextModal('请手动复制', t);
      toast(ok ? '已复制全文' : '浏览器不允许自动复制，已打开全文');
      setTimeout(() => { btn.textContent = old; }, 1800);
    } catch (e) {
      btn.textContent = old;
      toast('长文本已过期');
    }
  }

  async function viewLong(id) {
    try {
      showTextModal('长文本内容', await fetchText(id));
    } catch (e) {
      toast('长文本已过期');
    }
  }

  /* ================= 发送文字 ================= */

  const input = $('input');

  function autoGrow() {
    input.style.height = 'auto';
    input.style.height = Math.min(132, input.scrollHeight) + 'px';
  }

  function updateSendState() {
    const has = input.value.trim().length > 0;
    $('btnSend').disabled = !(has && S.wsOpen);
  }

  input.addEventListener('input', () => { autoGrow(); updateSendState(); });

  input.addEventListener('keydown', (e) => {
    if (e.isComposing || e.keyCode === 229) return; // 中文输入法确认候选词
    if (e.key === 'Enter' && !e.shiftKey) {
      e.preventDefault();
      sendChat();
    }
  });

  $('btnSend').addEventListener('click', sendChat);

  async function sendChat() {
    const raw = input.value.replace(/\s+$/, '');
    if (!raw) return;
    input.value = '';
    autoGrow();
    updateSendState();

    if (!S.wsOpen) { toast('连接已断开，正在重连…'); return; }
    if (S.target !== 'all' && !S.users.some((u) => u.id === S.target)) {
      toast('对方已离线，请重新选择接收人');
      S.target = 'all';
      renderMembers();
      return;
    }

    const bytes = new TextEncoder().encode(raw).length;
    if (bytes > 3000) { sendLongText(raw); return; }

    const cid = uid();
    S.seen.add(cid);
    addOwnChat(cid, raw);
    wsSend({ t: 'chat', cid: cid, to: S.target, body: raw });
  }

  async function sendLongText(text) {
    const cid = uid();
    S.seen.add(cid);
    const size = new TextEncoder().encode(text).length;
    if (size > 12 * 1024 * 1024) { toast('文本超过 12MB，请改用文件发送'); return; }
    let id;
    try {
      const r = await api('/text', {
        method: 'POST',
        headers: { 'Content-Type': 'text/plain; charset=utf-8' },
        body: text
      });
      const d = await r.json();
      if (!d.ok) { toast(d.reason || '长文本保存失败'); return; }
      id = d.id;
      textCache.set(id, text);
    } catch (e) { toast('长文本保存失败'); return; }
    addOwnLong(id, text.slice(0, 110), size);
    wsSend({ t: 'longtext', cid: cid, to: S.target, textId: id, preview: text.slice(0, 110), size: size });
  }

  /* ================= 文件：发送 ================= */

  $('fileInput').addEventListener('change', (e) => {
    const files = e.target.files;
    e.target.value = '';
    if (files && files.length) sendFiles(files);
  });

  async function sendFiles(files) {
    const list = Array.from(files || []).filter((f) => f && f.size > 0);
    if (!list.length) { toast('没有可发送的文件'); return; }
    if (S.target !== 'all' && !S.users.some((u) => u.id === S.target)) {
      toast('对方已离线，请重新选择接收人');
      return;
    }
    if (list.length > 1) toast('将依次发送 ' + list.length + ' 个文件…', 2600);
    for (let i = 0; i < list.length; i++) {
      await sendOneFile(list[i]);
    }
  }

  async function fileCRC(file) {
    let crc = 0xFFFFFFFF;
    const CH = 4 << 20;
    for (let off = 0; off < file.size; off += CH) {
      const end = Math.min(off + CH, file.size);
      const buf = new Uint8Array(await file.slice(off, end).arrayBuffer());
      for (let i = 0; i < buf.length; i++) crc = CRC_TABLE[(crc ^ buf[i]) & 0xFF] ^ (crc >>> 8);
    }
    return (crc ^ 0xFFFFFFFF) >>> 0;
  }

  async function sendOneFile(file) {
    let crc = 0;
    if (file.size <= SMALL_LIMIT) {
      try { crc = await fileCRC(file); } catch (e) { crc = 0; }
    }
    let resp;
    try {
      resp = await api('/file/offer', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ to: S.target, name: file.name, size: file.size, crc32: crc })
      });
    } catch (e) { toast('发送失败：网络异常'); return; }
    const d = await resp.json();
    if (!d.ok) { toast(d.reason || '发送失败'); return; }
    pendingFiles.set(d.fileId, file);
    addOwnFile(d.fileId, file, crc);
  }

  function addOwnFile(fileId, file, crc) {
    const m = { from: S.id, fromName: S.name, ts: Date.now(), to: S.target };
    const b = bubble(m, {});
    const refs = fileLayout(b.body, {
      fileName: file.name, fileSize: file.size, crc32: crc, fileId: fileId
    });
    refs.action.textContent = '等待对方接收';
    refs.action.disabled = true;
    refs.status.textContent = '对方点击接收后开始直传（不经过硬盘）';
    fileCards.set(fileId, refs);
    append(b.row);
  }

  function onPushReq(m) {
    const file = pendingFiles.get(m.fileId);
    if (!file) {
      wsSend({ t: 'filegone', fileId: m.fileId });
      return;
    }
    const refs = fileCards.get(m.fileId);
    if (refs) { refs.status.textContent = '正在传输…'; refs.status.classList.remove('bad'); }
    api('/file/upload?token=' + encodeURIComponent(m.token), {
      method: 'POST',
      headers: { 'Content-Type': 'application/octet-stream' },
      body: file
    }).then((r) => {
      if (!r.ok && refs) { refs.status.textContent = '传输失败'; refs.status.classList.add('bad'); }
    }).catch(() => {
      if (refs) { refs.status.textContent = '传输中断'; refs.status.classList.add('bad'); }
    });
  }

  function onFileEvent(m) {
    const refs = fileCards.get(m.fileId);
    if (!refs) return;
    refs.status.classList.remove('bad');
    if (m.state === 'done') {
      refs.status.textContent = '已送达' + (m.peer ? '：' + m.peer : '') + ' · ' + fmtBytes(m.size || 0);
    } else if (m.state === 'cancel') {
      refs.status.textContent = '对方取消了接收';
      refs.status.classList.add('bad');
    } else {
      refs.status.textContent = m.reason || '传输失败';
      refs.status.classList.add('bad');
    }
  }

  /* ================= 文件：接收 ================= */

  function fileLayout(host, info) {
    const card = document.createElement('div');
    card.className = 'fcard';
    const icon = document.createElement('div');
    icon.className = 'ficon';
    icon.textContent = '📦';
    const box = document.createElement('div');
    box.className = 'finfo';
    const name = document.createElement('div');
    name.className = 'fname';
    name.textContent = info.fileName;
    const meta = document.createElement('div');
    meta.className = 'fmeta';
    meta.textContent = fmtBytes(info.fileSize) + (info.fileSize > SMALL_LIMIT ? ' · 大文件（浏览器原生下载）' : '');
    const barWrap = document.createElement('div');
    barWrap.className = 'bar';
    barWrap.hidden = true;
    const fill = document.createElement('div');
    fill.className = 'fill';
    barWrap.appendChild(fill);
    const status = document.createElement('div');
    status.className = 'fstatus';
    box.append(name, meta, barWrap, status);
    const action = document.createElement('button');
    action.className = 'fbtn';
    card.append(icon, box, action);
    host.appendChild(card);
    return { card: card, bar: barWrap, fill: fill, status: status, action: action };
  }

  function appendFile(m) {
    const b = bubble(m, {});
    const refs = fileLayout(b.body, m);
    refs.action.textContent = '接收';
    refs.action.onclick = () => startReceive(m, refs);
    fileCards.set(m.fileId, refs);
    append(b.row);
  }

  function nativeDownload(m, refs) {
    const url = '/file/pull?id=' + encodeURIComponent(m.fileId) +
      '&u=' + encodeURIComponent(S.id) + '&t=' + encodeURIComponent(m.ticket || '');
    const a = document.createElement('a');
    a.href = url;
    a.download = m.fileName || 'file';
    document.body.appendChild(a);
    a.click();
    a.remove();
    refs.status.textContent = '已交给浏览器下载，进度请查看浏览器下载列表';
    refs.action.textContent = '重新下载';
    refs.action.disabled = false;
    refs.action.onclick = () => nativeDownload(m, refs);
  }

  async function startReceive(m, refs) {
    if (m.fileSize > SMALL_LIMIT) { nativeDownload(m, refs); return; }

    refs.bar.hidden = false;
    refs.status.classList.remove('bad');
    refs.status.textContent = '正在连接…';
    refs.action.textContent = '取消';
    refs.action.disabled = false;

    const ctrl = new AbortController();
    refs.action.onclick = () => {
      refs.action.disabled = true;
      ctrl.abort();
    };

    const t0 = performance.now();
    let got = 0, crc = 0xFFFFFFFF, lastT = t0, lastB = 0;
    try {
      const resp = await api('/file/pull?id=' + encodeURIComponent(m.fileId), { signal: ctrl.signal });
      if (!resp.ok) throw new Error('HTTP ' + resp.status);
      const reader = resp.body.getReader();
      const chunks = [];
      while (true) {
        const rd = await reader.read();
        if (rd.done) break;
        const v = rd.value;
        chunks.push(v);
        got += v.length;
        for (let i = 0; i < v.length; i++) crc = CRC_TABLE[(crc ^ v[i]) & 0xFF] ^ (crc >>> 8);

        const now = performance.now();
        if (now - lastT > 200) {
          const pct = m.fileSize ? Math.min(100, (got / m.fileSize) * 100) : 0;
          refs.fill.style.width = pct.toFixed(1) + '%';
          const speed = (got - lastB) / ((now - lastT) / 1000);
          const left = speed > 0 ? (m.fileSize - got) / speed : 0;
          refs.status.textContent = pct.toFixed(0) + '% · ' + fmtBytes(speed) + '/s · 剩余 ' + Math.max(0, Math.round(left)) + 's';
          lastT = now;
          lastB = got;
        }
      }

      refs.fill.style.width = '100%';
      const final = (crc ^ 0xFFFFFFFF) >>> 0;
      let note = '';
      if (m.crc32 && final !== m.crc32) {
        note = '（校验不一致，文件可能损坏）';
        refs.status.classList.add('bad');
      }
      if (m.fileSize && got !== m.fileSize) {
        note = note || '（字节数不符，可能被截断）';
        refs.status.classList.add('bad');
      }

      const blob = new Blob(chunks, { type: 'application/octet-stream' });
      const url = URL.createObjectURL(blob);
      const a = document.createElement('a');
      a.href = url;
      a.download = m.fileName || 'file';
      document.body.appendChild(a);
      a.click();
      a.remove();
      setTimeout(() => URL.revokeObjectURL(url), 20000);

      refs.status.textContent = '已完成 ' + fmtBytes(got) + (note ? ' ' + note : '，已保存到下载目录');
      refs.action.textContent = '重新接收';
      refs.action.disabled = false;
      refs.action.onclick = () => startReceive(m, refs);
    } catch (e) {
      refs.bar.hidden = true;
      refs.status.classList.add('bad');
      refs.action.disabled = false;
      if (e && e.name === 'AbortError') {
        refs.status.textContent = '已取消接收';
      } else {
        refs.status.textContent = '接收失败（' + (e && e.message ? e.message : '网络异常') + '），可重试';
      }
      refs.action.textContent = '重试';
      refs.action.onclick = () => startReceive(m, refs);
    }
  }

  /* ================= 改昵称 / 二维码 ================= */

  $('btnNick').addEventListener('click', () => {
    const n = prompt('输入新昵称（最多 16 字）', S.name);
    if (n === null) return;
    const name = n.trim().slice(0, 16);
    if (!name) return;
    wsSend({ t: 'rename', body: name });
  });

  $('btnQr').addEventListener('click', async () => {
    try {
      const r = await api('/info');
      const d = await r.json();
      showQRModal(d.url, d.code);
    } catch (e) { toast('获取进房地址失败'); }
  });

  function showQRModal(url, code) {
    const sheet = $('sheet');
    sheet.innerHTML = '';
    const h = document.createElement('h3');
    h.textContent = '手机扫码进房';
    const qrbox = document.createElement('div');
    qrbox.className = 'qrbox';
    try { qrbox.appendChild(qrSVG(url)); } catch (e) { qrbox.textContent = '二维码生成失败'; }
    const ur = document.createElement('div');
    ur.className = 'urlrow';
    ur.textContent = url;
    const tip = document.createElement('div');
    tip.style.cssText = 'font-size:12px;color:#8a9099;margin-top:8px';
    tip.textContent = code ? '访问码已包含在链接中，扫码即可直接进入。' : '当前未设置访问码。';
    const row = document.createElement('div');
    row.className = 'row';
    const copy = document.createElement('button');
    copy.className = 'ok';
    copy.textContent = '复制链接';
    copy.addEventListener('click', async () => {
      const ok = await copyText(url);
      toast(ok ? '已复制进房链接' : '复制失败，请手动复制');
    });
    const close = document.createElement('button');
    close.className = 'cancel';
    close.textContent = '关闭';
    close.addEventListener('click', closeModal);
    row.append(copy, close);
    sheet.append(h, qrbox, ur, tip, row);
    openModal();
  }

  /* ================= QR 编码（离线字节模式 / L 级 / 版本 1-10） ================= */

  const QR_EXP = new Uint8Array(512), QR_LOG = new Uint8Array(256);
  (function () {
    let x = 1;
    for (let i = 0; i < 255; i++) { QR_EXP[i] = x; QR_LOG[x] = i; x <<= 1; if (x & 0x100) x ^= 0x11D; }
    for (let i = 255; i < 512; i++) QR_EXP[i] = QR_EXP[i - 255];
  })();
  const qrMul = (a, b) => (a === 0 || b === 0) ? 0 : QR_EXP[QR_LOG[a] + QR_LOG[b]];
  const QR_TAB = [null,
    [19, 7, 1], [34, 10, 1], [55, 15, 1], [80, 20, 1], [108, 26, 1],
    [136, 18, 2], [156, 20, 2], [194, 24, 2], [232, 30, 2], [274, 18, 4]];
  const QR_ALIGN = [null, [], [6, 18], [6, 22], [6, 26], [6, 30], [6, 34], [6, 22, 38], [6, 24, 42], [6, 26, 46], [6, 28, 50]];

  function qrDivisor(deg) {
    const g = new Uint8Array(deg);
    g[deg - 1] = 1;
    let root = 1;
    for (let i = 0; i < deg; i++) {
      for (let j = 0; j < deg; j++) {
        g[j] = qrMul(g[j], root);
        if (j + 1 < deg) g[j] ^= g[j + 1];
      }
      root = qrMul(root, 2);
    }
    return g;
  }

  function qrRemainder(data, divisor) {
    const res = new Uint8Array(divisor.length);
    for (let k = 0; k < data.length; k++) {
      const factor = data[k] ^ res[0];
      res.copyWithin(0, 1);
      res[res.length - 1] = 0;
      for (let i = 0; i < divisor.length; i++) res[i] ^= qrMul(divisor[i], factor);
    }
    return res;
  }

  function qrMatrix(text) {
    const bytes = new TextEncoder().encode(text);
    let ver = 1;
    for (; ver <= 10; ver++) {
      const need = bytes.length * 8 + 4 + (ver <= 9 ? 8 : 16);
      if (need <= QR_TAB[ver][0] * 8) break;
    }
    if (ver > 10) throw new Error('too long');
    const dataCw = QR_TAB[ver][0], ecCw = QR_TAB[ver][1], blocks = QR_TAB[ver][2];
    const countBits = ver <= 9 ? 8 : 16;

    const bits = [];
    const push = (val, len) => { for (let i = len - 1; i >= 0; i--) bits.push((val >>> i) & 1); };
    push(4, 4);
    push(bytes.length, countBits);
    for (let i = 0; i < bytes.length; i++) push(bytes[i], 8);
    push(0, Math.min(4, dataCw * 8 - bits.length));
    while (bits.length % 8 !== 0) bits.push(0);
    const padBytes = [0xEC, 0x11];
    for (let i = 0; bits.length < dataCw * 8; i++) push(padBytes[i % 2], 8);

    const dataBytes = [];
    for (let i = 0; i < bits.length; i += 8) {
      let v = 0;
      for (let j = 0; j < 8; j++) v = (v << 1) | bits[i + j];
      dataBytes.push(v);
    }

    const perBlock = Math.floor(dataCw / blocks);
    const longCount = dataCw % blocks;
    const divisor = qrDivisor(ecCw);
    const dBlocks = [], eBlocks = [];
    let offset = 0;
    for (let i = 0; i < blocks; i++) {
      const len = perBlock + (i >= blocks - longCount ? 1 : 0);
      const blk = dataBytes.slice(offset, offset + len);
      offset += len;
      dBlocks.push(blk);
      eBlocks.push(qrRemainder(blk, divisor));
    }
    const finalCw = [];
    for (let i = 0; i < perBlock + 1; i++)
      for (let b = 0; b < blocks; b++) if (i < dBlocks[b].length) finalCw.push(dBlocks[b][i]);
    for (let i = 0; i < ecCw; i++)
      for (let b = 0; b < blocks; b++) finalCw.push(eBlocks[b][i]);

    const size = ver * 4 + 17;
    const mod = [], fn = [];
    for (let y = 0; y < size; y++) { mod.push(new Array(size).fill(0)); fn.push(new Array(size).fill(false)); }
    const setFn = (x, y, dark) => {
      if (x < 0 || y < 0 || x >= size || y >= size) return;
      mod[y][x] = dark ? 1 : 0; fn[y][x] = true;
    };
    const drawFinder = (cx, cy) => {
      for (let dy = -4; dy <= 4; dy++) for (let dx = -4; dx <= 4; dx++) {
        const d = Math.max(Math.abs(dx), Math.abs(dy));
        setFn(cx + dx, cy + dy, d !== 2 && d !== 4);
      }
    };
    for (let i = 0; i < size; i++) { setFn(6, i, i % 2 === 0); setFn(i, 6, i % 2 === 0); }
    drawFinder(3, 3); drawFinder(size - 4, 3); drawFinder(3, size - 4);
    const pos = QR_ALIGN[ver];
    for (let i = 0; i < pos.length; i++) for (let j = 0; j < pos.length; j++) {
      if ((i === 0 && j === 0) || (i === 0 && j === pos.length - 1) || (i === pos.length - 1 && j === 0)) continue;
      const cx = pos[i], cy = pos[j];
      for (let dy = -2; dy <= 2; dy++) for (let dx = -2; dx <= 2; dx++)
        setFn(cx + dx, cy + dy, Math.max(Math.abs(dx), Math.abs(dy)) !== 1);
    }

    const data = 0b01 << 3;
    let rem = data;
    for (let i = 0; i < 10; i++) rem = (rem << 1) ^ ((rem >>> 9 & 1) * 0x537);
    const fmt = ((data << 10) | rem) ^ 0x5412;
    const bit = (v, i) => ((v >>> i) & 1) !== 0;
    for (let i = 0; i <= 5; i++) setFn(8, i, bit(fmt, i));
    setFn(8, 7, bit(fmt, 6)); setFn(8, 8, bit(fmt, 7)); setFn(7, 8, bit(fmt, 8));
    for (let i = 9; i < 15; i++) setFn(14 - i, 8, bit(fmt, i));
    for (let i = 0; i < 8; i++) setFn(size - 1 - i, 8, bit(fmt, i));
    for (let i = 8; i < 15; i++) setFn(8, size - 15 + i, bit(fmt, i));
    setFn(8, size - 8, true);

    if (ver >= 7) {
      let r = ver;
      for (let i = 0; i < 12; i++) r = (r << 1) ^ ((r >>> 11 & 1) * 0x1F25);
      const vbits = (ver << 12) | r;
      for (let i = 0; i < 18; i++) {
        const b = bit(vbits, i);
        const a = size - 11 + i % 3, c = Math.floor(i / 3);
        setFn(a, c, b); setFn(c, a, b);
      }
    }

    let idx = 0;
    for (let right = size - 1; right >= 1; right -= 2) {
      if (right === 6) right = 5;
      for (let vert = 0; vert < size; vert++) {
        for (let j = 0; j < 2; j++) {
          const x = right - j;
          const upward = ((right + 1) & 2) === 0;
          const y = upward ? size - 1 - vert : vert;
          if (!fn[y][x] && idx < finalCw.length * 8) {
            const b = (finalCw[idx >>> 3] >>> (7 - (idx & 7))) & 1;
            mod[y][x] = b ^ ((x + y) & 1 ? 0 : 1);
            idx++;
          }
        }
      }
    }
    return { size: size, modules: mod };
  }

  function qrSVG(text) {
    const NS = 'http://www.w3.org/2000/svg';
    const q = qrMatrix(text);
    const svg = document.createElementNS(NS, 'svg');
    svg.setAttribute('viewBox', '0 0 ' + (q.size + 4) + ' ' + (q.size + 4));
    svg.setAttribute('shape-rendering', 'crispEdges');
    const bg = document.createElementNS(NS, 'rect');
    bg.setAttribute('width', '100%');
    bg.setAttribute('height', '100%');
    bg.setAttribute('fill', '#fff');
    svg.appendChild(bg);
    for (let y = 0; y < q.size; y++) {
      for (let x = 0; x < q.size; x++) {
        if (!q.modules[y][x]) continue;
        const r = document.createElementNS(NS, 'rect');
        r.setAttribute('x', String(x + 2));
        r.setAttribute('y', String(y + 2));
        r.setAttribute('width', '1');
        r.setAttribute('height', '1');
        r.setAttribute('fill', '#000');
        svg.appendChild(r);
      }
    }
    return svg;
  }

  /* ================= 拖拽 / 粘贴 ================= */

  let dragDepth = 0;
  const hasFiles = (e) => e.dataTransfer && Array.from(e.dataTransfer.types || []).indexOf('Files') >= 0;

  window.addEventListener('dragenter', (e) => {
    if (!hasFiles(e)) return;
    e.preventDefault();
    dragDepth++;
    $('drop').classList.remove('hidden');
  });
  window.addEventListener('dragover', (e) => {
    if (!hasFiles(e)) return;
    e.preventDefault();
    e.dataTransfer.dropEffect = 'copy';
  });
  window.addEventListener('dragleave', (e) => {
    if (!hasFiles(e)) return;
    dragDepth = Math.max(0, dragDepth - 1);
    if (dragDepth === 0) $('drop').classList.add('hidden');
  });
  window.addEventListener('drop', (e) => {
    if (!e.dataTransfer) return;
    e.preventDefault();
    dragDepth = 0;
    $('drop').classList.add('hidden');
    if (e.dataTransfer.files && e.dataTransfer.files.length) sendFiles(e.dataTransfer.files);
  });

  input.addEventListener('paste', (e) => {
    const cd = e.clipboardData;
    if (!cd) return;
    const items = cd.items || [];
    const files = [];
    for (let i = 0; i < items.length; i++) {
      if (items[i].kind === 'file') {
        const f = items[i].getAsFile();
        if (f) files.push(f);
      }
    }
    if (files.length) {
      e.preventDefault();
      sendFiles(files);
    }
  });

  window.addEventListener('resize', () => {
    if (window.innerWidth > 760) $('members').classList.remove('open');
  });

  /* ================= 启动 ================= */

  autoGrow();
  updateSendState();
  connect();
})();
