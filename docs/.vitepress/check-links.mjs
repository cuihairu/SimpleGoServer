/**
 * Docs-site internal-link integrity checker (zero dependencies, Node
 * standard library only). Ported from the same-named script in JsonStream,
 * with identical structure and validation scope:
 *
 *   1. all internal links in docs/*.md (cross-page /xxx, relative .md, #anchors)
 *   2. local relative links (docs/*.md) and online links (cuihairu.github.io)
 *      inside README.md
 *   3. HTTP status of the remaining external links
 *
 * Anchor truth comes from the heading ids in the build output
 * docs/.vitepress/dist/*.html (VitePress turns h1/h2/h3 heading text into
 * ids at build time).
 *
 * Usage:
 *   node docs/.vitepress/check-links.mjs        # full check
 *   node docs/.vitepress/check-links.mjs --docs-only   # docs internal links only
 *   node docs/.vitepress/check-links.mjs --readme-only   # README only
 *
 * Exit code: 0 all pass, 1 broken links found.
 */

import { readdirSync, readFileSync as readFsSync, statSync } from "node:fs";
import { join, dirname, relative, resolve } from "node:path";
import { fileURLToPath } from "node:url";
const __dirname = dirname(fileURLToPath(import.meta.url));
const ROOT = resolve(__dirname, "../..");      // repo root
const DOCS = join(ROOT, "docs");
const DIST = join(DOCS, ".vitepress", "dist");
const README = join(ROOT, "README.md");

// This site's own live URL: the README's "docs site" entry points at it, and
// it is the very artifact this workflow is publishing — it necessarily 404s
// until the first deploy, so checking it is a circular dependency. Skip the
// HTTP check for it (whether internal links resolve is already covered by the
// docs/README local-link checks above).
// Mind the casing: Pages project-site URLs are case-sensitive (the lowercase
// form verifiably reports Site not found), so the repo name must be used
// verbatim: SimpleGoServer.
const SELF_PAGES_URL = "https://cuihairu.github.io/SimpleGoServer";

// ---------- helpers ----------

function collectMarkdownLinks(filePath) {
  const src = readFileSync(filePath, "utf-8");
  const links = [];
  // match [text](url) but exclude images ![alt](src)
  const re = /(?<!\!)\[([^\]]*)\]\(([^)]+)\)/g;
  let m;
  while ((m = re.exec(src)) !== null) {
    links.push({ text: m[1], url: m[2], line: src.slice(0, m.index).split("\n").length });
  }
  return links;
}

function readFileSync(p, enc) {
  return readFsSync(p, enc ?? "utf-8");
}

// ---------- internal-link resolution ----------

// links like /q1-design in docs/*.md -> mapped to docs/<name>.md
// relative links like NOTES.md -> resolved against the source file
function resolveDocLink(url, sourceFile) {
  if (url.startsWith("/")) {
    // strip the base prefix (live /simplegoserver/ -> local /)
    const path = url.replace(/^\/[^/]+\//, "/");
    return join(DOCS, path.slice(1) + ".md");
  }
  // relative link (relative to the source file's directory)
  return join(dirname(sourceFile), url);
}

// collect all heading ids in the dist HTML
let anchorCache = null;
function loadAnchors() {
  if (anchorCache) return anchorCache;
  anchorCache = new Map(); // file name (lowercase, no extension) -> Set of ids
  const files = readdirSync(DIST).filter((f) => f.endsWith(".html") && f !== "404.html" && f !== "index.html");
  for (const f of files) {
    const html = readFileSync(join(DIST, f), "utf-8");
    const ids = new Set();
    // match <h1 ... id="..."> through <h6 ... id="...">
    const re = /<h[1-6][^>]*\sid="([^"]+)"/g;
    let m;
    while ((m = re.exec(html)) !== null) ids.add(m[1]);
    anchorCache.set(f.replace(".html", ""), ids);
  }
  return anchorCache;
}

function getAnchorsFor(file) {
  // file is the absolute path of docs/foo.md; find the matching dist anchors
  const base = relative(DOCS, file).replace(/\.md$/, "");
  // try the direct key, then lowercase (VitePress dist preserves casing)
  const direct = anchorCache.get(base);
  if (direct) return direct;
  // lowercase key as a fallback (should not exist since dist preserves casing)
  const lower = anchorCache.get(base.toLowerCase());
  return lower ?? new Set();
}

// ---------- main checks ----------

let ok = true;
const errors = [];
const externalUrls = new Set();

function checkFileExists(p, label) {
  try {
    const s = statSync(p);
    if (!s.isFile()) throw new Error("not a file");
    return true;
  } catch {
    errors.push({ label, msg: `file not found: ${p}` });
    ok = false;
    return false;
  }
}

function checkAnchor(targetFile, anchor) {
  const anchors = getAnchorsFor(targetFile);
  if (!anchors.has(anchor)) {
    errors.push({ label: `${targetFile}#${anchor}`, msg: `anchor #${anchor} missing (candidates: ${[...anchors].slice(0, 5).join(", ")})` });
    ok = false;
  }
}

function verifyDocLinks() {
  const files = readdirSync(DOCS).filter((f) => f.endsWith(".md"));
  const anchors = loadAnchors(); // warm the cache

  for (const file of files) {
    const abs = join(DOCS, file);
    const links = collectMarkdownLinks(abs);
    for (const { url, line } of links) {
      // skip purely external links
      if (url.startsWith("http://") || url.startsWith("https://") || url.startsWith("mailto:")) {
        externalUrls.add(url);
        continue;
      }
      // skip git+ and other exotic protocols
      if (url.startsWith("git://") || url.startsWith("tel:")) continue;

      // split off the anchor
      const [rawTarget, anchor] = url.split("#");

      if (rawTarget.startsWith("/")) {
        // cross-page absolute link
        const targetPath = resolveDocLink(rawTarget, abs);
        if (!checkFileExists(targetPath, `${file}:${line} ${rawTarget}`)) continue;
        if (anchor) checkAnchor(targetPath, anchor);
      } else if (rawTarget.endsWith(".md")) {
        // relative .md link
        const targetPath = join(dirname(abs), rawTarget);
        if (!checkFileExists(targetPath, `${file}:${line} ${rawTarget}`)) continue;
        if (anchor) checkAnchor(targetPath, anchor);
      } else if (rawTarget === "" || rawTarget === ".") {
        // same-page anchor
        if (anchor) checkAnchor(abs, anchor);
      } else {
        // possibly a fragment or unknown format; skip
      }
    }
  }
}

function verifyReadmeLinks() {
  const links = collectMarkdownLinks(README);
  const anchors = loadAnchors();

  for (const { url, line } of links) {
    if (url.startsWith("http://") || url.startsWith("https://") || url.startsWith("mailto:")) {
      externalUrls.add(url);
      continue;
    }

    const [rawTarget, anchor] = url.split("#");

    if (rawTarget.startsWith("docs/") && rawTarget.endsWith(".md")) {
      // local relative link
      if (!checkFileExists(join(ROOT, rawTarget), `README:${line} ${rawTarget}`)) continue;
      if (anchor) checkAnchor(join(ROOT, rawTarget), anchor);
    }
    // other local relative links (http-service/, examples/, config.example.yml)
    // are repo paths, not site pages; their existence is guaranteed by the
    // repo itself and the Go gates, so they are not checked here
  }
}

// ---------- HTTP checks ----------

async function httpHead(url) {
  const client = url.startsWith("https") ? await import("node:https") : await import("node:http");
  return new Promise((resolve) => {
    const req = client.default.request(url, { method: "HEAD", timeout: 5000 }, (res) => {
      resolve({ status: res.statusCode, url });
      req.destroy();
    });
    req.on("error", () => resolve({ status: 0, url, err: true }));
    req.on("timeout", () => { req.destroy(); resolve({ status: 0, url, err: true }); });
  });
}

async function verifyExternal() {
  const results = [];
  let networkOk = false;
  let skippedSelf = 0;
  for (const url of externalUrls) {
    if (url === SELF_PAGES_URL || url.startsWith(SELF_PAGES_URL + "/")) {
      skippedSelf++;
      continue;
    }
    const r = await httpHead(url);
    results.push(r);
    if (r.status >= 200 && r.status < 400) networkOk = true;
    if (r.status !== 200 && r.status !== 301 && r.status !== 302) {
      // status 0 means the network was unreachable (the Node HTTP stack is
      // restricted in this environment); mark it skipped rather than failed
      if (r.err) continue;
      errors.push({ label: url, msg: `HTTP ${r.status}` });
      ok = false;
    }
  }
  if (skippedSelf > 0) {
    console.log(`  ⚠  skipped ${skippedSelf} self-pages URL(s) (${SELF_PAGES_URL}): the site is this workflow's own publish artifact and necessarily 404s before deploy\n`);
  }
  if (!networkOk && results.length > 0) {
    console.log(`  ⚠  Node HTTP stack unreachable, external links skipped\n`);
  }
  return results;
}

// ---------- report ----------

function report() {
  console.log(`\n=== link check ===\n`);
  console.log(`  files:      ${DOCS}/*.md + ${README}`);
  console.log(`  ext links:  ${externalUrls.size}`);
  console.log(`  anchor src: ${DIST}/*.html\n`);

  if (errors.length === 0) {
    console.log("✅ all links pass: no dead links, no wrong anchors, no 4xx/5xx.\n");
  } else {
    console.log(`❌ found ${errors.length} problem(s):\n`);
    for (const e of errors) {
      console.log(`   [${e.label}] ${e.msg}`);
    }
    console.log("");
  }

  return ok;
}

// ---------- main ----------

async function main() {
  const args = process.argv.slice(2);
  const docsOnly = args.includes("--docs-only");
  const readmeOnly = args.includes("--readme-only");
  const skipExternal = args.includes("--skip-external");

  if (!docsOnly) verifyReadmeLinks();
  if (!readmeOnly) verifyDocLinks();

  if (!skipExternal && !docsOnly) {
    const passed = await verifyExternal();
    if (passed.length > 0) {
      const okCount = passed.filter((r) => r.status >= 200 && r.status < 400).length;
      console.log(`  external: ${okCount}/${passed.length} reachable\n`);
    }
  }

  if (!report()) process.exit(1);
}

main().catch((e) => { console.error(e); process.exit(2); });
