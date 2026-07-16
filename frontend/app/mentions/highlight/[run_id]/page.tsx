"use client";

// Mention highlight view — renders the archived (S3) page HTML with every
// brand/product mention wrapped in a coloured <mark>
// (GET /mentions-api/runs/{id}/highlight; scripts stripped server-side).
//
// Layout: sticky brand side panel on the left; the page itself on the right.
// The iframe is sized to its FULL content height (measured via
// contentDocument + ResizeObserver), so there's no inner scrollbar — the
// browser window scrolls the article like a normal page.
//
// Interaction: click a brand to ISOLATE it (other brands' marks go
// transparent) and step through its mentions with ‹ › — we scroll the PARENT
// window to each mark (iframe offset + mark offset). Marks inside hidden
// containers (Forbes renders mobile + desktop copies of tables; one is
// display:none) are excluded from counts and navigation — scrolling to them
// is a no-op and was why jump-links "mostly didn't work".
//
// The iframe carries sandbox WITHOUT allow-scripts (nothing executable is
// left in the HTML) but WITH allow-same-origin, so this page can reach into
// contentDocument to measure, restyle marks and locate them — no postMessage.

import "@ant-design/v5-patch-for-react-19";
import React from "react";
import { use } from "react";
import Link from "next/link";
import { Alert, Button, Card, ConfigProvider, Segmented, Tag, Typography } from "antd";
import { ArrowLeftOutlined, ExportOutlined, LeftOutlined, RightOutlined } from "@ant-design/icons";
import axios from "axios";

const { Text } = Typography;

const API_BASE = process.env.NEXT_PUBLIC_API_URL || "http://localhost:8000/sem-api";
const MENTIONS = `${API_BASE}/mentions-api`;

// Must mirror _PALETTE in backend/app/mentions/highlight.py (bg, text).
const PALETTE: Array<[string, string]> = [
  ["#fef08a", "#713f12"],
  ["#bbf7d0", "#14532d"],
  ["#bfdbfe", "#1e3a8a"],
  ["#fbcfe8", "#831843"],
  ["#ddd6fe", "#4c1d95"],
  ["#fed7aa", "#7c2d12"],
  ["#a5f3fc", "#164e63"],
  ["#e9d5ff", "#581c87"],
  ["#d9f99d", "#365314"],
  ["#fecaca", "#7f1d1d"],
];

type BrandAgg = {
  brand_name: string;
  mentions: number;
  products: string[];
  // stored (catalogued) mentions per product — same numbers as the overview
  product_counts?: Record<string, number>;
  linked: number;
};
type RunDetail = {
  id: number;
  url: string;
  status: string;
  created_at: string | null;
  mention_count: number;
  brands: BrandAgg[];
};

type MarkRef = { el: HTMLElement; brand: string; product: string; css: string };

// One selection model for both panel sections: isolate a brand OR a product.
type Selection = { kind: "brand" | "product"; name: string } | null;

function shortUrl(url: string): string {
  try {
    const u = new URL(url);
    return u.pathname.length > 1 ? u.pathname : u.hostname;
  } catch {
    return url;
  }
}

// Hidden (display:none ancestor) elements have no client rects — but that
// alone is not enough: nav items and max-height:0 collapsed panels can keep
// zero-area rects, and visibility:hidden/opacity:0 keep full rects. Forbes
// pages carry duplicate mobile/desktop renders, so this filters out half the
// marks; it must not miss the CSS-clipped ones.
function isVisible(el: HTMLElement): boolean {
  const rects = el.getClientRects();
  let hasArea = false;
  for (let i = 0; i < rects.length; i++) {
    if (rects[i].width > 0.5 && rects[i].height > 0.5) {
      hasArea = true;
      break;
    }
  }
  if (!hasArea) return false;
  const maybe = el as HTMLElement & { checkVisibility?: (opts?: object) => boolean };
  if (
    typeof maybe.checkVisibility === "function" &&
    !maybe.checkVisibility({ checkOpacity: true, checkVisibilityCSS: true })
  ) {
    return false;
  }
  // Ancestor overflow clipping (max-height:0 collapse etc.): the mark keeps
  // rects but they fall entirely outside the clipping ancestor's box.
  const doc = el.ownerDocument;
  const win = doc.defaultView;
  if (win) {
    const r = el.getBoundingClientRect();
    let cur = el.parentElement;
    let hops = 0;
    while (cur && cur !== doc.body && hops++ < 40) {
      const cs = win.getComputedStyle(cur);
      if (/hidden|clip/.test(cs.overflowY) || /hidden|clip/.test(cs.overflowX)) {
        const cr = cur.getBoundingClientRect();
        if (
          r.bottom <= cr.top + 0.5 ||
          r.top >= cr.bottom - 0.5 ||
          r.right <= cr.left + 0.5 ||
          r.left >= cr.right - 0.5
        ) {
          return false;
        }
      }
      cur = cur.parentElement;
    }
  }
  return true;
}

// ── generic hidden-content reveal ──
// Forbes templates hide inactive tab panes / expanders behind template-
// specific CSS classes; with scripts stripped they'd stay invisible forever.
// Rather than whitelisting class names per template, we detect any mark that
// is invisible and decide: is it a DUPLICATE of something already visible
// (Forbes ships identical hidden mobile/desktop twin renders — leave those
// hidden), or genuinely trapped content (force its hidden ancestors open)?
// "Duplicate" = same surface string inside an identical context subtree.
// The context key mirrors count_occurrences() in backend highlight.py —
// keep the two in sync.
const CTX_KEY_MIN_CHARS = 120;
const CTX_KEY_SLICE = 2000;

const normWs = (s: string) => s.replace(/\s+/g, " ").trim();

function contextKey(el: HTMLElement, doc: Document): string {
  let cur: HTMLElement = el.parentElement || el;
  while (
    cur.parentElement &&
    cur !== doc.body &&
    normWs(cur.textContent || "").length < CTX_KEY_MIN_CHARS
  ) {
    cur = cur.parentElement;
  }
  return `${normWs(el.textContent || "")}¦${normWs(cur.textContent || "").slice(0, CTX_KEY_SLICE)}`;
}

function forceReveal(el: HTMLElement, doc: Document): void {
  const win = doc.defaultView;
  if (!win) return;
  let cur: HTMLElement | null = el;
  let hops = 0;
  while (cur && cur !== doc.body && hops++ < 40) {
    const cs = win.getComputedStyle(cur);
    if (cs.display === "none") {
      cur.style.setProperty("display", "block", "important");
    }
    if (cs.visibility === "hidden" || cs.visibility === "collapse") {
      cur.style.setProperty("visibility", "visible", "important");
    }
    if (parseFloat(cs.opacity) === 0) {
      cur.style.setProperty("opacity", "1", "important");
    }
    if (parseFloat(cs.maxHeight) === 0) {
      cur.style.setProperty("max-height", "none", "important");
    }
    if (cs.height === "0px") {
      cur.style.setProperty("height", "auto", "important");
    }
    if (cur.hasAttribute("hidden")) {
      cur.removeAttribute("hidden");
    }
    cur = cur.parentElement;
  }
}

// ── generic hidden CONTENT reveal (not just marks) ──
// Forbes templates hide whole editorial sections behind arbitrary CSS classes
// (tab panes, FAQ sections like `hide-in-other-categories`, expanders). With
// scripts stripped they could never be opened, and whitelisting class names
// per template is a losing game. Instead: any hidden element whose text does
// NOT already appear in the visible document is genuinely trapped content —
// force it open. Hidden elements whose text IS visible elsewhere are
// duplicate mobile/desktop renders — leave them hidden. No template
// knowledge required; new templates are covered automatically.
function revealHiddenContent(doc: Document): void {
  const win = doc.defaultView;
  if (!win || !doc.body) return;
  // Corpus of currently-visible text for twin detection.
  const walker = doc.createTreeWalker(doc.body, NodeFilter.SHOW_TEXT);
  const parts: string[] = [];
  let tn: Node | null;
  while ((tn = walker.nextNode())) {
    const p = (tn as Text).parentElement;
    if (!p) continue;
    const r = p.getBoundingClientRect();
    if (r.width > 0.5 && r.height > 0.5) parts.push(tn.textContent || "");
  }
  const visibleText = normWs(parts.join(" ")).toLowerCase();
  const revealedKeys = new Set<string>();
  // Document order: revealing a section makes its own hidden children
  // "hidden roots" by the time we reach them.
  const all = doc.body.querySelectorAll<HTMLElement>("*");
  for (let i = 0; i < all.length; i++) {
    const el = all[i];
    if (el.closest("header,nav,footer")) continue; // site chrome stays as-is
    const rect = el.getBoundingClientRect();
    if (rect.width > 0.5 && rect.height > 0.5) continue; // visible
    const parent = el.parentElement;
    if (!parent) continue;
    const pr = parent.getBoundingClientRect();
    if (!(pr.width > 0.5 && pr.height > 0.5)) continue; // not the hidden ROOT
    const text = normWs(el.textContent || "");
    if (text.length < 30) continue; // no meaningful content trapped
    const cs = win.getComputedStyle(el);
    if (cs.position === "fixed") continue; // overlays/modals — not content
    if (el.getAttribute("role") === "dialog" || el.hasAttribute("aria-modal")) continue;
    const key = text.slice(0, 120).toLowerCase();
    if (revealedKeys.has(key)) continue; // twin of something we revealed
    if (visibleText.includes(key)) continue; // twin of visible content
    forceReveal(el, doc);
    const now = el.getBoundingClientRect();
    if (now.width > 0.5 && now.height > 0.5) revealedKeys.add(key);
  }
}

function revealTrappedMarks(marks: HTMLElement[], doc: Document): void {
  const visibleKeys = new Set<string>();
  const hidden: Array<{ el: HTMLElement; key: string }> = [];
  for (const el of marks) {
    const key = contextKey(el, doc);
    if (isVisible(el)) visibleKeys.add(key);
    else hidden.push({ el, key });
  }
  const revealed = new Set<string>();
  for (const h of hidden) {
    // A visible twin exists (or we already revealed one instance of this
    // exact content) — this copy is a duplicate render, keep it hidden.
    if (visibleKeys.has(h.key) || revealed.has(h.key)) continue;
    forceReveal(h.el, doc);
    if (isVisible(h.el)) revealed.add(h.key);
  }
}

export default function HighlightPage({ params }: { params: Promise<{ run_id: string }> }) {
  const { run_id } = use(params);
  const [run, setRun] = React.useState<RunDetail | null>(null);
  const [html, setHtml] = React.useState<string | null>(null);
  const [error, setError] = React.useState<string | null>(null);
  const [loading, setLoading] = React.useState(true);

  const iframeRef = React.useRef<HTMLIFrameElement | null>(null);
  const roRef = React.useRef<ResizeObserver | null>(null);
  // all marks in document order + each mark's original inline style
  const marksRef = React.useRef<MarkRef[]>([]);
  const [iframeHeight, setIframeHeight] = React.useState(900);
  const [domCounts, setDomCounts] = React.useState<Record<string, number> | null>(null);
  // product name → { count of visible marks, owning brand (for the colour dot) }
  const [productCounts, setProductCounts] = React.useState<Record<string, { count: number; brand: string }> | null>(null);
  const [selected, setSelected] = React.useState<Selection>(null);
  const [navPos, setNavPos] = React.useState(0); // position within the selection's visible marks
  const [panelTab, setPanelTab] = React.useState<"brands" | "products">("brands");

  React.useEffect(() => {
    let cancelled = false;
    (async () => {
      setLoading(true);
      setError(null);
      try {
        const [detailRes, htmlRes] = await Promise.all([
          axios.get<RunDetail>(`${MENTIONS}/runs/${run_id}`),
          axios.get<string>(`${MENTIONS}/runs/${run_id}/highlight`, {
            responseType: "text",
            timeout: 120_000,
            transformResponse: [(d: string) => d], // keep raw text
          }),
        ]);
        if (cancelled) return;
        setRun(detailRes.data);
        setHtml(htmlRes.data);
      } catch (e: unknown) {
        if (cancelled) return;
        const err = e as { response?: { data?: { detail?: string } }; message?: string };
        setError(err?.response?.data?.detail || err?.message || String(e));
      } finally {
        if (!cancelled) setLoading(false);
      }
    })();
    return () => {
      cancelled = true;
    };
  }, [run_id]);

  // Size the iframe to its full content so the WINDOW scrolls, not the frame.
  const measure = React.useCallback(() => {
    const doc = iframeRef.current?.contentDocument;
    if (!doc) return;
    const h = Math.max(doc.documentElement?.scrollHeight || 0, doc.body?.scrollHeight || 0);
    if (h > 200) setIframeHeight(h);
  }, []);

  // Index the marks once the iframe has rendered the srcDoc.
  const onIframeLoad = React.useCallback(() => {
    const doc = iframeRef.current?.contentDocument;
    if (!doc) return;
    const els = Array.from(doc.querySelectorAll<HTMLElement>("mark[data-mention]"));
    // Open ALL hidden containers trapping unique content (generic — no
    // per-template class list); duplicate twin renders stay hidden. First the
    // content-level pass (FAQ sections, tab panes — marks or not), then the
    // mark-level pass for anything CSS-clipped in subtler ways.
    revealHiddenContent(doc);
    revealTrappedMarks(els, doc);
    marksRef.current = els.map((el) => ({
      el,
      brand: el.getAttribute("data-brand") || "(unknown)",
      product: el.getAttribute("data-product") || "",
      css: el.style.cssText,
    }));
    const counts: Record<string, number> = {};
    const pCounts: Record<string, { count: number; brand: string }> = {};
    for (const m of marksRef.current) {
      if (!isVisible(m.el)) continue; // hidden duplicate render
      counts[m.brand] = (counts[m.brand] || 0) + 1;
      if (m.product) {
        const agg = (pCounts[m.product] ||= { count: 0, brand: m.brand });
        agg.count += 1;
      }
    }
    setDomCounts(counts);
    setProductCounts(pCounts);
    measure();
    // Late-loading images/fonts change the layout — keep the height in sync.
    roRef.current?.disconnect();
    if (typeof ResizeObserver !== "undefined" && doc.body) {
      roRef.current = new ResizeObserver(() => measure());
      roRef.current.observe(doc.body);
    }
  }, [measure]);

  React.useEffect(() => () => roRef.current?.disconnect(), []);

  const matchesSel = React.useCallback(
    (m: MarkRef, sel: Selection) =>
      !!sel && (sel.kind === "brand" ? m.brand === sel.name : m.product === sel.name),
    [],
  );

  const selMarks = React.useMemo<MarkRef[]>(
    () =>
      selected
        ? marksRef.current.filter((m) => matchesSel(m, selected) && isVisible(m.el))
        : [],
    // marksRef is stable; recompute when selection or the indexed doc changes
    [selected, matchesSel, domCounts],
  );

  // Apply isolation styling + current-mark ring whenever selection/nav changes,
  // and scroll the parent window to the current mark.
  React.useEffect(() => {
    const current = selected ? selMarks[navPos] : undefined;
    for (const m of marksRef.current) {
      if (!selected || matchesSel(m, selected)) {
        m.el.style.cssText = m.css; // restore full colour
      } else {
        m.el.style.cssText = "background:transparent;color:inherit;padding:0;"; // dimmed
      }
      m.el.style.outline = m === current ? "2px solid #0f172a" : "";
      m.el.style.outlineOffset = m === current ? "2px" : "";
    }
    if (current && iframeRef.current) {
      // Mark rect is relative to the iframe viewport; with a full-height
      // frame (no inner scroll) that equals its offset from the frame's top.
      const frameTop = iframeRef.current.getBoundingClientRect().top + window.scrollY;
      const markTop = current.el.getBoundingClientRect().top;
      window.scrollTo({
        top: Math.max(0, frameTop + markTop - window.innerHeight * 0.35),
        behavior: "smooth",
      });
    }
  }, [selected, matchesSel, navPos, selMarks]);

  const toggleSelect = (kind: "brand" | "product", name: string) => {
    setSelected((prev) => (prev && prev.kind === kind && prev.name === name ? null : { kind, name }));
    setNavPos(0);
  };

  const step = (dir: 1 | -1) => {
    if (!selMarks.length) return;
    setNavPos((p) => (p + dir + selMarks.length) % selMarks.length);
  };

  // Brands arrive sorted by occurrence count desc — the same order the
  // backend uses to assign palette colours, so colours are locked in from the
  // ORIGINAL index BEFORE the alphabetical display sort. Counts shown are
  // visible marks in the DOM — exactly what the stepper walks through — with
  // the run's occurrence counts as the pre-index fallback (same numbers the
  // overview shows).
  const legendBase = (run?.brands || []).map((b, i) => ({
    ...b,
    count: domCounts ? (domCounts[b.brand_name] ?? 0) : b.mentions,
    bg: PALETTE[i % PALETTE.length][0],
    fg: PALETTE[i % PALETTE.length][1],
  }));
  const legend = [...legendBase].sort((a, b) => a.brand_name.localeCompare(b.brand_name));

  // Products carry their owning brand's colour; counts are visible DOM marks.
  const brandColor: Record<string, [string, string]> = {};
  for (const b of legendBase) brandColor[b.brand_name] = [b.bg, b.fg];
  const productLegend = Object.entries(productCounts || {})
    .map(([name, agg]) => ({
      name,
      brand: agg.brand,
      count: agg.count,
      bg: (brandColor[agg.brand] || PALETTE[0])[0],
      fg: (brandColor[agg.brand] || PALETTE[0])[1],
    }))
    .sort((a, b) => a.name.localeCompare(b.name));

  // One row for either section: colour dot, label, count (= visible marks,
  // exactly what ‹ › steps through), isolate on click.
  const renderItem = (kind: "brand" | "product", name: string, count: number, bg: string, fg: string, title?: string) => {
    const active = selected?.kind === kind && selected.name === name;
    const empty = count === 0;
    return (
      <div key={`${kind}:${name}`} style={{ marginBottom: 4 }}>
        <button
          onClick={() => !empty && toggleSelect(kind, name)}
          title={
            empty
              ? "No visible occurrences on the rendered page"
              : active ? `Click to show all ${kind}s` : `Isolate ${name}`
          }
          style={{
            display: "flex", alignItems: "center", gap: 8, width: "100%",
            fontSize: 12.5, fontWeight: 600, padding: "6px 10px", borderRadius: 8,
            background: "#ffffff", cursor: empty ? "default" : "pointer",
            border: active ? `2px solid ${fg}` : "1px solid #e6ebf2",
            color: "#0f172a",
            opacity: empty ? 0.4 : selected && !active ? 0.55 : 1,
          }}
        >
          <span style={{ width: 10, height: 10, borderRadius: 999, background: bg, border: `1px solid ${fg}`, flexShrink: 0 }} />
          <span
            title={title || name}
            style={{ flex: 1, minWidth: 0, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap", textAlign: "left" }}
          >
            {name}
          </span>
          <span style={{ color: "#94a3b8", fontWeight: 500 }}>{count}</span>
        </button>
        {active && selMarks.length > 0 && (
          <div
            style={{
              display: "flex", alignItems: "center", justifyContent: "space-between",
              gap: 6, padding: "5px 8px", margin: "4px 0 2px",
              background: "#f8fafc", border: "1px solid #e6ebf2", borderRadius: 8,
            }}
          >
            <Button size="small" icon={<LeftOutlined />} onClick={() => step(-1)} />
            <Text style={{ fontSize: 12, color: "#0f172a", fontWeight: 600 }}>
              {navPos + 1} / {selMarks.length}
            </Text>
            <Button size="small" icon={<RightOutlined />} onClick={() => step(1)} />
          </div>
        )}
      </div>
    );
  };

  return (
    <ConfigProvider theme={{ token: { colorPrimary: "#ea580c", borderRadius: 10 } }}>
      <div className="cx-scope cx-ember" style={{ maxWidth: 1680, margin: "0 auto", padding: "16px 20px 40px" }}>
        <div style={{ display: "flex", gap: 16, alignItems: "flex-start" }}>
          {/* ── sticky side panel ── */}
          <aside
            style={{
              width: 280,
              flexShrink: 0,
              position: "sticky",
              top: 12,
              maxHeight: "calc(100vh - 24px)",
              overflowY: "auto",
            }}
          >
            <Card size="small" className="cx-card" styles={{ body: { padding: 14 } }}>
              <Link href="/mentions" style={{ fontSize: 12.5, color: "#64748b" }}>
                <ArrowLeftOutlined /> Back to mentions
              </Link>
              <div style={{ margin: "10px 0 2px" }}>
                <span className="cx-eyebrow">Highlight view</span>
              </div>
              <div style={{ fontSize: 14.5, fontWeight: 700, color: "#0f172a", lineHeight: 1.35, wordBreak: "break-word" }}>
                {run ? shortUrl(run.url) : `Run #${run_id}`}
              </div>
              <div style={{ margin: "8px 0 12px", display: "flex", alignItems: "center", gap: 8, flexWrap: "wrap" }}>
                {run && <Tag style={{ marginInlineEnd: 0 }}>{run.mention_count} mentions</Tag>}
                {run && (
                  <a href={run.url} target="_blank" rel="noreferrer">
                    <Button size="small" icon={<ExportOutlined />}>Live page</Button>
                  </a>
                )}
              </div>

              {legend.length > 0 && (
                <>
                  <Segmented
                    block
                    size="small"
                    value={panelTab}
                    onChange={(v) => {
                      setPanelTab(v as "brands" | "products");
                      setSelected(null);
                      setNavPos(0);
                    }}
                    options={[
                      { label: `Brands (${legend.length})`, value: "brands" },
                      { label: `Products (${productLegend.length})`, value: "products" },
                    ]}
                    style={{ marginBottom: 8 }}
                  />
                  <button
                    onClick={() => { setSelected(null); setNavPos(0); }}
                    style={{
                      display: "block", width: "100%", textAlign: "left",
                      fontSize: 12.5, fontWeight: 600, padding: "6px 10px", borderRadius: 8,
                      background: "#ffffff", cursor: "pointer", marginBottom: 4,
                      border: selected === null ? "2px solid #0f172a" : "1px solid #e6ebf2",
                      color: "#0f172a",
                    }}
                  >
                    Show everything
                  </button>
                  {panelTab === "brands" &&
                    legend.map((b) => renderItem("brand", b.brand_name, b.count, b.bg, b.fg))}
                  {panelTab === "products" && productLegend.length === 0 && (
                    <Text type="secondary" style={{ fontSize: 12 }}>
                      No product mentions on this page.
                    </Text>
                  )}
                  {panelTab === "products" &&
                    productLegend.map((p) =>
                      renderItem("product", p.name, p.count, p.bg, p.fg, `${p.name} — ${p.brand}`),
                    )}
                </>
              )}
            </Card>
          </aside>

          {/* ── the page itself — full height, window scrolls ── */}
          <main style={{ flex: 1, minWidth: 0 }}>
            {loading && <div className="cx-loading" style={{ marginBottom: 12 }} />}
            {error && <Alert type="error" showIcon message="Couldn't build the highlight view" description={error} style={{ marginBottom: 12 }} />}

            {html && (
              <div style={{ border: "1px solid #e6ebf2", borderRadius: 10, overflow: "hidden", background: "#ffffff" }}>
                <iframe
                  ref={iframeRef}
                  title="Highlighted page"
                  srcDoc={html}
                  onLoad={onIframeLoad}
                  // No allow-scripts: content is inert (scripts stripped server-side).
                  // allow-same-origin lets this page measure + restyle marks.
                  sandbox="allow-same-origin allow-popups allow-popups-to-escape-sandbox"
                  style={{
                    width: "100%",
                    height: iframeHeight,
                    border: "none",
                    display: "block",
                    background: "#ffffff",
                  }}
                />
              </div>
            )}

            {!loading && !error && !html && (
              <Card size="small" className="cx-card">
                <Text type="secondary">No HTML available for this run.</Text>
              </Card>
            )}
          </main>
        </div>
      </div>
    </ConfigProvider>
  );
}
