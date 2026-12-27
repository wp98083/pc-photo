// 백그라운드 전송 담당 (서비스 워커)
// 화면을 다른 앱으로 바꿔도 이 부분은 계속 돌아가며 보냄.
// 끊기면 브라우저가 나중에(인터넷 되면) 자동으로 다시 깨워서 이어서 보냄 (Background Sync).
const OWNER = "wp98083", REPO = "pc-photo-data";
const G = `https://api.github.com/repos/${OWNER}/${REPO}/git`;

let dbp = null;
function idb() {
  return dbp || (dbp = new Promise((ok, no) => {
    const r = indexedDB.open("pcphoto", 2);
    r.onupgradeneeded = () => {
      const d = r.result;
      if (!d.objectStoreNames.contains("q")) d.createObjectStore("q", { keyPath: "id" });
      if (!d.objectStoreNames.contains("k")) d.createObjectStore("k");
    };
    r.onsuccess = () => ok(r.result);
    r.onerror = () => { dbp = null; no(r.error); };
  }));
}
const req = r => new Promise((ok, no) => { r.onsuccess = () => ok(r.result); r.onerror = () => no(r.error); });
async function st(name, mode) { return (await idb()).transaction(name, mode).objectStore(name); }
const getAll = async () => req((await st("q", "readonly")).getAll());
const put = async o => req((await st("q", "readwrite")).put(o));
const del = async id => req((await st("q", "readwrite")).delete(id));
const token = async () => req((await st("k", "readonly")).get("token"));

async function tell(msg) {
  const cs = await self.clients.matchAll({ includeUncontrolled: true, type: "window" });
  cs.forEach(c => c.postMessage(msg));
}
const sleep = ms => new Promise(z => setTimeout(z, ms));

async function git(tok, method, path, body) {
  const ac = new AbortController(), tm = setTimeout(() => ac.abort(), 120000);
  let r;
  try {
    r = await fetch(G + path, {
      method, cache: "no-store", signal: ac.signal,
      headers: { "Authorization": "Bearer " + tok, "Accept": "application/vnd.github+json" },
      body: body ? JSON.stringify(body) : undefined
    });
  } finally { clearTimeout(tm); }
  if (!r.ok) { const e = new Error("git " + r.status); e.status = r.status; throw e; }
  return r.json();
}
function b64(buf) {
  const u = new Uint8Array(buf); let s = "";
  for (let i = 0; i < u.length; i += 0x8000) s += String.fromCharCode.apply(null, u.subarray(i, i + 0x8000));
  return btoa(s);
}

let busy = null;
function run() {
  if (!busy) busy = work().finally(() => { busy = null; });
  return busy;
}

async function work() {
  const tok = await token();
  if (!tok) return;
  for (let round = 0; round < 20; round++) {
    const items = await getAll();
    if (!items.length) { tell({ type: "idle" }); return; }
    tell({ type: "start", ids: items.map(o => o.id) });
    let q = items.filter(o => !o.sha), err = null;
    async function w() {
      while (q.length) {
        const o = q.shift();
        try {
          const content = b64(await o.file.arrayBuffer());
          o.sha = (await git(tok, "POST", "/blobs", { content, encoding: "base64" })).sha;
          await put(o);
        } catch (e) { err = err || e; if (e.status == 401 || e.status == 403) q = []; }
      }
    }
    await Promise.all([w(), w(), w()]);
    const ready = items.filter(o => o.sha);
    if (ready.length && !(err && (err.status == 401 || err.status == 403))) {
      let ok = false;
      for (let i = 0; i < 6 && !ok; i++) {
        try {
          const head = (await git(tok, "GET", "/ref/heads/main?t=" + Date.now())).object.sha;
          const base = (await git(tok, "GET", "/commits/" + head)).tree.sha;
          const tree = await git(tok, "POST", "/trees", { base_tree: base,
            tree: ready.map(o => ({ path: o.path, mode: "100644", type: "blob", sha: o.sha })) });
          const nc = await git(tok, "POST", "/commits", { message: "phone", tree: tree.sha, parents: [head] });
          await git(tok, "PATCH", "/refs/heads/main", { sha: nc.sha });
          ok = true;
        } catch (e) {
          if (e.status == 401 || e.status == 403) { err = e; break; }
          if (i == 5) err = err || e;
          await sleep(500 + Math.random() * 1500);
        }
      }
      if (ok) for (const o of ready) { await del(o.id); tell({ type: "done", id: o.id }); }
    }
    if (err) { tell({ type: "error", status: err.status || 0 }); throw err; }   // → 브라우저가 나중에 다시 깨움
  }
}

self.addEventListener("install", () => self.skipWaiting());
self.addEventListener("activate", e => e.waitUntil(self.clients.claim()));
self.addEventListener("sync", e => { if (e.tag === "upload") e.waitUntil(run()); });
self.addEventListener("message", e => { if (e.data === "run") e.waitUntil(run().catch(() => {})); });
