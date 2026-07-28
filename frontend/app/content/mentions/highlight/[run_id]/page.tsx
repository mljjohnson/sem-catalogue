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

type MarkRef = { el: HTMLElement; brand: string; product: string; css: string; steppable: boolean };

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

// ── the one style-relax engine ──
// "WHY is this element hidden?" — enumerate the computed-style causes
// (display:none, max-height/height collapse, 0fr grid rows, visibility,
// opacity, offscreen transform parking, [hidden]) and neutralise each with
// !important inline styles. The original inline style is saved under
// data-audit-prior (guarded by `tag`) so callers can undo the EXACT edit.
// Every interaction path escalates to this engine when a class convention
// doesn't measurably react — that is what makes the mechanism template-
// independent: outcomes are verified, conventions are just optimisations.
function relaxEl(el: HTMLElement, win: Window, tag = "data-audit-forced"): void {
  const cs = win.getComputedStyle(el);
  // Grid-collapse pattern: display:grid with a 0fr row track (computes to a
  // 0px used value). height:auto can't open it — the track must be relaxed.
  const gridCollapsed =
    (cs.display === "grid" || cs.display === "inline-grid") &&
    /\b0(?:px|fr)\b/.test(cs.gridTemplateRows);
  // Offscreen parking (translateX(-9999px) etc.) — transforms don't affect
  // layout, so nothing else in the ladder would bring these back.
  let offscreen = false;
  if (cs.transform && cs.transform !== "none") {
    const m = cs.transform.match(/matrix(?:3d)?\(([^)]+)\)/);
    if (m) {
      const p = m[1].split(",").map((x) => parseFloat(x));
      const tx = p.length > 6 ? p[12] : p[4];
      const ty = p.length > 6 ? p[13] : p[5];
      offscreen = Math.abs(tx) > 2000 || Math.abs(ty) > 2000;
    }
  }
  const needs =
    cs.display === "none" ||
    parseFloat(cs.maxHeight) === 0 ||
    cs.height === "0px" ||
    gridCollapsed ||
    offscreen ||
    cs.visibility === "hidden" ||
    cs.visibility === "collapse" ||
    parseFloat(cs.opacity) === 0 ||
    el.hasAttribute("hidden");
  if (!needs) return;
  if (!el.hasAttribute(tag)) {
    el.setAttribute("data-audit-prior", el.style.cssText);
    el.setAttribute(tag, "1");
  }
  if (cs.display === "none") el.style.setProperty("display", "block", "important");
  if (parseFloat(cs.maxHeight) === 0) el.style.setProperty("max-height", "none", "important");
  if (cs.height === "0px") el.style.setProperty("height", "auto", "important");
  if (gridCollapsed) el.style.setProperty("grid-template-rows", "none", "important");
  if (offscreen) el.style.setProperty("transform", "none", "important");
  if (cs.visibility === "hidden" || cs.visibility === "collapse") {
    el.style.setProperty("visibility", "visible", "important");
  }
  if (parseFloat(cs.opacity) === 0) el.style.setProperty("opacity", "1", "important");
  el.removeAttribute("hidden");
}

// Exact undo of relaxEl (and of the inline hides switchPane applies).
function restoreForced(el: HTMLElement, tag = "data-audit-forced"): void {
  if (!el.hasAttribute(tag)) return;
  el.style.cssText = el.getAttribute("data-audit-prior") || "";
  el.removeAttribute("data-audit-prior");
  el.removeAttribute(tag);
}

function forceReveal(el: HTMLElement, doc: Document): void {
  const win = doc.defaultView;
  if (!win) return;
  let cur: HTMLElement | null = el;
  let hops = 0;
  while (cur && cur !== doc.body && hops++ < 40) {
    relaxEl(cur, win);
    cur = cur.parentElement;
  }
}

// ── the one verified pane switch ──
// Show `show`, hide its currently-visible group-mates. Ladder:
//   0. restore any inline forcing a previous switch left on the group;
//   1. move the site's `active` class (native styling when the CSS keys on it);
//   2. measured inline: hide the visible mates, relax `show`.
// The outcome — isVisible(show) — is checked after EVERY rung and a rung that
// didn't react is rolled back, so a template whose CSS ignores `active` costs
// one class-flip round trip, never a broken widget. Used by contract tabs,
// convention-less (index-correlated) tabs, active-item carousels and the
// stepper — one primitive, one behaviour.
function switchPane(group: HTMLElement[], show: HTMLElement, win: Window): boolean {
  if (!group.includes(show)) return false;
  for (const g of group) restoreForced(g, "data-audit-pane");
  const prior = group.map((g) => ({ g, cls: g.getAttribute("class") || "" }));
  for (const g of group) g.classList.toggle("active", g === show);
  if (isVisible(show)) return true;
  for (const { g, cls } of prior) g.setAttribute("class", cls);
  if (isVisible(show)) return true; // natural state already shows it
  const mates = group.filter((g) => g !== show && isVisible(g));
  for (const g of mates) {
    if (!g.hasAttribute("data-audit-pane")) {
      g.setAttribute("data-audit-prior", g.style.cssText);
      g.setAttribute("data-audit-pane", "1");
    }
    g.style.setProperty("display", "none", "important");
  }
  relaxEl(show, win, "data-audit-pane");
  if (isVisible(show)) return true;
  for (const g of [...mates, show]) restoreForced(g, "data-audit-pane");
  return false;
}

// A transform-track carousel: slides overflow the viewport but overflow-x is
// hidden/clip and the track is positioned by translateX — scrollLeft is inert,
// so arrows and drag can't move it. Make it a REAL scroller: overflow-x auto
// plus neutralising horizontal translations on the first two descendant
// levels (transforms don't affect scroll geometry, so scrollWidth already
// accounts for every slide). Applied ON DEMAND when a control or a drag needs
// it — never as a load-time rewrite of the whole page.
function normalizeScroller(c: HTMLElement, win: Window & typeof globalThis): void {
  if (/auto|scroll/.test(win.getComputedStyle(c).overflowX)) return;
  c.style.setProperty("overflow-x", "auto", "important");
  const lvl1 = Array.from(c.children).filter((k): k is HTMLElement => k instanceof win.HTMLElement);
  const lvl2 = lvl1.flatMap((k) =>
    Array.from(k.children).filter((g): g is HTMLElement => g instanceof win.HTMLElement),
  );
  for (const k of [...lvl1, ...lvl2]) {
    const t = win.getComputedStyle(k).transform;
    if (!t || t === "none") continue;
    const m = t.match(/matrix(?:3d)?\(([^)]+)\)/);
    if (!m) continue;
    const p = m[1].split(",").map((x) => parseFloat(x));
    const tx = p.length > 6 ? p[12] : p[4];
    if (Math.abs(tx) > 1) k.style.setProperty("transform", "none", "important");
  }
}

// ── steppable classification ──
// A mark is steppable (counted + reachable with ‹ ›) if it is visible, or if
// it is hidden with NO visible twin (same surface + context) — i.e. genuinely
// trapped inside a collapsed tab pane / accordion. Hidden marks that DO have a
// visible twin are Forbes' duplicate mobile/desktop renders — excluded.
// Nothing is force-revealed at load: the page keeps its natural state and the
// stepper opens the right tab/accordion on demand (activateFor).
function computeSteppable(marks: HTMLElement[], doc: Document): Set<HTMLElement> {
  const steppable = new Set<HTMLElement>();
  const visibleKeys = new Set<string>();
  const hidden: Array<{ el: HTMLElement; key: string }> = [];
  for (const el of marks) {
    const key = contextKey(el, doc);
    if (isVisible(el)) {
      steppable.add(el);
      visibleKeys.add(key);
    } else {
      hidden.push({ el, key });
    }
  }
  const claimed = new Set<string>();
  for (const h of hidden) {
    if (visibleKeys.has(h.key) || claimed.has(h.key)) continue; // duplicate render
    steppable.add(h.el);
    claimed.add(h.key);
  }
  return steppable;
}

// ── native-style interactivity, driven from the parent frame ──
// The snapshot's own JS is stripped — and re-running it cannot revive the
// widgets: the DOM was captured post-initialisation, so widget code sees
// "already initialised" state flags and never re-binds (verified empirically
// against the raw snapshot with scripts intact). Instead the parent frame
// installs ONE generic click handler with zero widget-name / template-class
// knowledge:
//   1. tab buttons (data-tab / aria-controls contract) switch panes;
//   2. any interactive element whose nearby ancestor holds a hidden content
//      branch — or that NAMES a pane via aria-controls / data-target /
//      href="#…" — toggles that branch open/closed; covers accordions,
//      chevron dropdowns, FAQs, read-mores on ANY template, present or future;
//   3. convention-less tab bars are matched by sibling-group geometry
//      (N controls ↔ N panes, exactly one visible) and index-switched;
//   4. any directional control (next/prev/left/right by class or aria-label,
//      or a small glyph-only button) beside a horizontally overflowing
//      scroller pages it — clipped transform-track carousels are normalised
//      into real scrollers on demand — or advances an active-item switcher.
//
// THE INVARIANT that makes this template-independent: every rung MEASURES its
// outcome (isVisible / scroll geometry) and, when a class convention didn't
// react, escalates to computed-style-level inline forcing (relaxEl /
// switchPane) with exact-undo tagging — or returns false so the click falls
// through to the next rung. Class conventions are optimisations for native
// styling, never requirements. Don't add unverified fire-and-forget paths.

// Resolve `selector` to the match NEAREST to `near`. Forbes snapshots repeat
// element ids per widget copy and per mobile/desktop render (#card_details…
// on twin renders, a generic #tab2 on EVERY product card), so document-global
// getElementById / querySelector routinely land on the wrong widget's twin —
// the contract then "succeeds" over there while the widget in front of the
// user never reacts. Nearest wins: walk up from `near`; the first ancestor
// containing a candidate keeps the resolution inside the same widget.
function resolveNear(doc: Document, selector: string, near: HTMLElement): HTMLElement | null {
  let els: HTMLElement[];
  try {
    els = Array.from(doc.querySelectorAll<HTMLElement>(selector));
  } catch {
    return null;
  }
  if (els.length <= 1) return els[0] || null;
  let cur: HTMLElement | null = near;
  while (cur) {
    const inside = els.filter((e) => cur!.contains(e) && !e.contains(near));
    if (inside.length) return inside[0];
    cur = cur.parentElement;
  }
  return els[0];
}

// Tab contract (data-tab / aria-controls): resolve the pane by id and switch
// its sibling group via the verified switchPane ladder. Returns whether the
// pane MEASURABLY became visible — the click handler falls through to the
// generic paths when it didn't (id points nowhere, CSS ignores the class,
// pane group hidden some other way…), so a broken contract never eats the
// click.
function activateTab(btn: HTMLElement, doc: Document): boolean {
  const win = doc.defaultView;
  if (!win) return false;
  const paneId = btn.getAttribute("data-tab") || btn.getAttribute("aria-controls") || "";
  // nearest-to-the-button, never getElementById — pane ids repeat per widget
  const pane = paneId ? resolveNear(doc, `#${CSS.escape(paneId)}`, btn) : null;
  if (!pane || !pane.parentElement) return false;
  const group = Array.from(pane.parentElement.children).filter(
    (c): c is HTMLElement => c instanceof win.HTMLElement,
  );
  if (!switchPane(group, pane, win)) return false;
  // nav-button cosmetics (highlight state) — never load-bearing
  const nav = btn.closest('.tab-nav,[role="tablist"]') || btn.parentElement?.parentElement;
  if (nav) {
    for (const b of Array.from(nav.querySelectorAll<HTMLElement>('[data-tab],[role="tab"]'))) {
      b.classList.remove("active");
      if (b.hasAttribute("aria-selected")) b.setAttribute("aria-selected", "false");
    }
  }
  btn.classList.add("active");
  if (btn.hasAttribute("aria-selected")) btn.setAttribute("aria-selected", "true");
  return true;
}

const hasArea = (el: HTMLElement): boolean => {
  const r = el.getBoundingClientRect();
  return r.width > 0.5 && r.height > 0.5;
};

// "Would the site's own JS have reacted to a click here?" — buttons, links,
// ARIA roles, the site's analytics click tag, or a pointer cursor, checked on
// the target and a few ancestors. Gate for disclosure toggling so clicks on
// plain prose never rearrange the page.
function isInteractive(el: HTMLElement, win: Window): boolean {
  let cur: HTMLElement | null = el;
  for (let i = 0; cur && cur !== el.ownerDocument.body && i < 5; i++) {
    const tag = cur.tagName;
    if (tag === "BUTTON" || tag === "A" || tag === "SUMMARY") return true;
    const role = cur.getAttribute("role");
    if (role === "button" || role === "tab") return true;
    if (cur.hasAttribute("data-ecom-misc-click") || cur.hasAttribute("onclick")) return true;
    if (win.getComputedStyle(cur).cursor === "pointer") return true;
    cur = cur.parentElement;
  }
  return false;
}

// Reveal `parts` (hidden direct children of the visible `scope`). Try the
// site-wide `active`-class convention first — if the template's CSS keys off
// it, we get native styling (slide-open, chevron rotation) for free. If the
// parts stay hidden, unhide them with measured inline styles. Everything is
// tagged so closeDisclosure() can undo the EXACT edit. Returns success.
function revealParts(
  scope: HTMLElement,
  parts: HTMLElement[],
  header: HTMLElement | null,
  win: Window,
): boolean {
  const added: HTMLElement[] = [];
  for (const el of header && header !== scope ? [scope, header] : [scope]) {
    if (!el.classList.contains("active")) {
      el.classList.add("active");
      el.setAttribute("data-audit-active", "1");
      added.push(el);
    }
  }
  if (parts.some(isVisible)) {
    scope.setAttribute("data-audit-open", "class");
    if (header) header.setAttribute("data-audit-toggler", "1");
    return true;
  }
  for (const el of added) {
    el.classList.remove("active");
    el.removeAttribute("data-audit-active");
  }
  // Measured fallback. A part can be hidden by its own styles (display:none)
  // OR clipped by an ancestor's collapse (max-height:0 / height:0 + overflow
  // hidden on the wrap — the common "accordian" pattern), so relax every
  // element from the part up to and including the scope via the shared
  // relaxEl engine. Original inline style is saved for exact undo.
  for (const part of parts.slice(0, 4)) {
    let cur: HTMLElement | null = part;
    while (cur) {
      relaxEl(cur, win);
      if (cur === scope) break;
      cur = cur.parentElement;
    }
  }
  if (parts.some(isVisible)) {
    scope.setAttribute("data-audit-open", "forced");
    if (header) header.setAttribute("data-audit-toggler", "1");
    return true;
  }
  for (const el of [scope, ...Array.from(scope.querySelectorAll<HTMLElement>("[data-audit-forced]"))]) {
    if (!el.hasAttribute("data-audit-forced")) continue;
    el.style.cssText = el.getAttribute("data-audit-prior") || "";
    el.removeAttribute("data-audit-prior");
    el.removeAttribute("data-audit-forced");
  }
  return false;
}

// Exact undo of revealParts on `scope`.
function closeDisclosure(scope: HTMLElement): void {
  for (const el of Array.from(scope.querySelectorAll<HTMLElement>("[data-audit-active]"))) {
    el.classList.remove("active");
    el.removeAttribute("data-audit-active");
  }
  if (scope.hasAttribute("data-audit-active")) {
    scope.classList.remove("active");
    scope.removeAttribute("data-audit-active");
  }
  for (const el of [scope, ...Array.from(scope.querySelectorAll<HTMLElement>("[data-audit-forced]"))]) {
    if (!el.hasAttribute("data-audit-forced")) continue;
    el.style.cssText = el.getAttribute("data-audit-prior") || "";
    el.removeAttribute("data-audit-prior");
    el.removeAttribute("data-audit-forced");
  }
  for (const el of Array.from(scope.querySelectorAll<HTMLElement>("[data-audit-toggler]"))) {
    el.removeAttribute("data-audit-toggler");
  }
  scope.removeAttribute("data-audit-open");
}

// The generic disclosure toggle. Walk up from the clicked element; the first
// visible ancestor that has a hidden direct-child content branch (non-empty
// text, and NOT a duplicate of an already-visible sibling — Forbes ships
// hidden mobile/desktop twin renders that must stay hidden) is the widget
// wrap: open its hidden branch. A second click on the same toggler closes it.
function toggleDisclosure(target: HTMLElement, doc: Document): boolean {
  const win = doc.defaultView;
  if (!win) return false;
  const toggler = target.closest<HTMLElement>("[data-audit-toggler]");
  const openScope = toggler ? toggler.closest<HTMLElement>("[data-audit-open]") : null;
  if (openScope) {
    closeDisclosure(openScope);
    return true;
  }
  // Explicit contract FIRST: a control that NAMES its pane (aria-controls,
  // data-target, or an in-page href="#…") toggles that element wherever it
  // lives in the DOM — the structural walk below can only see panes that are
  // siblings of the clicked chain, and plenty of templates keep the pane
  // elsewhere. Outcome verified by revealParts like every other path.
  {
    let cur: HTMLElement | null = target;
    for (let i = 0; cur && cur !== doc.body && i < 6; i++) {
      const href: string = cur.tagName === "A" ? cur.getAttribute("href") || "" : "";
      const id: string =
        cur.getAttribute("aria-controls") ||
        (cur.getAttribute("data-target") || cur.getAttribute("data-bs-target") || "").replace(/^#/, "") ||
        (href.startsWith("#") && href.length > 1 ? href.slice(1) : "");
      const ref: HTMLElement | null = id ? resolveNear(doc, `#${CSS.escape(id)}`, cur) : null;
      if (ref && !ref.contains(cur)) {
        const refOpenScope = ref.closest<HTMLElement>("[data-audit-open]");
        if (refOpenScope && ref.hasAttribute("data-audit-ref")) {
          ref.removeAttribute("data-audit-ref");
          closeDisclosure(refOpenScope);
          if (cur.hasAttribute("aria-expanded")) cur.setAttribute("aria-expanded", "false");
          return true;
        }
        if (!isVisible(ref)) {
          // reveal scope = nearest ancestor with area, so collapsed wrappers
          // BETWEEN the pane and the page get relaxed too
          let rscope: HTMLElement | null = ref.parentElement;
          while (rscope && rscope !== doc.body && !hasArea(rscope)) rscope = rscope.parentElement;
          if (revealParts(rscope || ref, [ref], null, win)) {
            ref.setAttribute("data-audit-ref", "1");
            if (cur.hasAttribute("aria-expanded")) cur.setAttribute("aria-expanded", "true");
            return true;
          }
          // revealParts only cures STYLE hiders (display/visibility/opacity/
          // collapse chains). A pane CLIPPED out of its viewport — a carousel
          // track translated past an overflow:hidden box — needs the same
          // cause-driven machinery the mark stepper uses: measure WHY it's
          // hidden, unclip or force accordingly, and only claim success when
          // it MEASURES visible. Roll back on failure so a no-op click never
          // leaves half-relaxed hiders behind (they could unhide twin renders).
          const pre = new Set(Array.from(doc.querySelectorAll<HTMLElement>("[data-audit-forced]")));
          for (let p = 0; p < 4 && !isVisible(ref); p++) {
            const cause = hideCause(ref, doc);
            if (!cause) break;
            if (cause.kind !== "clip" || !unclip(ref, cause.root, win)) {
              forceReveal(ref, doc);
            }
          }
          if (isVisible(ref)) {
            (rscope || ref).setAttribute("data-audit-open", "forced");
            ref.setAttribute("data-audit-ref", "1");
            if (cur.hasAttribute("aria-expanded")) cur.setAttribute("aria-expanded", "true");
            return true;
          }
          for (const f of Array.from(doc.querySelectorAll<HTMLElement>("[data-audit-forced]"))) {
            if (pre.has(f)) continue;
            f.style.cssText = f.getAttribute("data-audit-prior") || "";
            f.removeAttribute("data-audit-prior");
            f.removeAttribute("data-audit-forced");
          }
        }
      }
      cur = cur.parentElement;
    }
  }
  if (!isInteractive(target, win)) return false;
  let branch: HTMLElement = target;
  let scope: HTMLElement | null = target.parentElement;
  for (let i = 0; scope && scope !== doc.body && i < 7; i++) {
    // Widgets are local: once the walk reaches something page-sized we're in
    // layout chrome, and "opening" anything there would unhide random junk.
    // (Fixed threshold — the iframe is sized to full content, so its
    // innerHeight is the whole page and can't be used as a yardstick.)
    if (scope.getBoundingClientRect().height > 4000) break;
    if (hasArea(scope)) {
      const kids = Array.from(scope.children).filter(
        (c): c is HTMLElement => c instanceof win.HTMLElement,
      );
      const visibleKeys = new Set<string>();
      for (const k of kids) {
        if (isVisible(k)) visibleKeys.add(normWs(k.textContent || "").slice(0, 300));
      }
      // hidden = fails the full clip-aware visibility check (display:none,
      // max-height collapse, ancestor overflow clipping — all count)
      const parts = kids.filter((k) => {
        if (k.contains(branch) || isVisible(k)) return false;
        const t = normWs(k.textContent || "");
        return t.length > 0 && !visibleKeys.has(t.slice(0, 300));
      });
      if (parts.length && revealParts(scope, parts, branch, win)) return true;
      // PARTIAL clamp ("see more" collapses): the content branch is VISIBLE
      // but vertically truncated — max-height/height/line-clamp behind
      // overflow hidden — so the hidden-parts contract above can't see it
      // (every kid passes isVisible). Open = relax the clamp and MEASURE the
      // height gain; roll back when nothing grew. Same mechanism unclip()
      // already uses on the stepper path — the click path was blind to it.
      const clamped = Array.from(scope.querySelectorAll<HTMLElement>("*")).filter((k) => {
        if (!(k instanceof win.HTMLElement) || k.contains(branch)) return false;
        if (!isVisible(k)) return false;
        const cs = win.getComputedStyle(k);
        if (!/hidden|clip/.test(cs.overflowY)) return false;
        return k.scrollHeight > k.clientHeight + 24;
      });
      for (const k of clamped.slice(0, 3)) {
        const beforeH = k.clientHeight;
        if (!k.hasAttribute("data-audit-forced")) {
          k.setAttribute("data-audit-prior", k.style.cssText);
          k.setAttribute("data-audit-forced", "1");
        }
        k.style.setProperty("height", "auto", "important");
        k.style.setProperty("max-height", "none", "important");
        k.style.setProperty("-webkit-line-clamp", "unset", "important");
        if (k.clientHeight > beforeH + 8) {
          scope.setAttribute("data-audit-open", "forced");
          branch.setAttribute("data-audit-toggler", "1");
          return true;
        }
        k.style.cssText = k.getAttribute("data-audit-prior") || "";
        k.removeAttribute("data-audit-prior");
        k.removeAttribute("data-audit-forced");
      }
    }
    branch = scope;
    scope = scope.parentElement;
  }
  return false;
}

// Convention-less tab bars: no data-tab, no aria-controls, no class contract —
// just N controls in a row and, somewhere under a shared ancestor, N panes
// with exactly one visible. That's the universal SHAPE of a tab widget, so
// match it by sibling-group geometry (same member count, same tag, mixed
// visibility) and switch via the verified switchPane ladder. No template
// class names involved; the duplicate-text guard keeps Forbes' hidden
// mobile/desktop twins from masquerading as panes.
function indexTabSwitch(target: HTMLElement, doc: Document): boolean {
  const win = doc.defaultView;
  if (!win) return false;
  if (!isInteractive(target, win)) return false;
  // the clicked control's position among its LIKE (same-tag) siblings
  let navEl: HTMLElement | null = null;
  let navIdx = 0;
  let navN = 0;
  let cur: HTMLElement | null = target;
  // Shallow walk + height bound: tab BUTTONS are small and the clicked node
  // sits at most a couple of levels inside one. Card grids also have same-tag
  // siblings, but their members are tall — without these bounds a click deep
  // inside a repeated card list could masquerade as a tab click.
  for (let i = 0; cur && cur.parentElement && cur !== doc.body && i < 4; i++) {
    const likes = Array.from(cur.parentElement.children).filter(
      (c): c is HTMLElement => c instanceof win.HTMLElement && c.tagName === cur!.tagName,
    );
    if (
      likes.length >= 2 && likes.length <= 15 &&
      likes.every((l) => hasArea(l) && l.getBoundingClientRect().height < 220)
    ) {
      navEl = cur;
      navIdx = likes.indexOf(cur);
      navN = likes.length;
      break;
    }
    cur = cur.parentElement;
  }
  if (!navEl || !navEl.parentElement || navIdx < 0) return false;
  const navParent = navEl.parentElement;
  let scope: HTMLElement | null = navParent.parentElement;
  for (let i = 0; scope && scope !== doc.body && i < 7; i++) {
    if (scope.getBoundingClientRect().height > 4000) break; // layout chrome
    for (const p of Array.from(scope.querySelectorAll<HTMLElement>("*"))) {
      if (!(p instanceof win.HTMLElement)) continue;
      if (p === navParent || p.contains(navParent) || navParent.contains(p)) continue;
      const kids = Array.from(p.children).filter(
        (c): c is HTMLElement => c instanceof win.HTMLElement,
      );
      if (kids.length !== navN) continue;
      if (!kids.every((k) => k.tagName === kids[0].tagName)) continue;
      const vis = kids.filter(isVisible);
      if (vis.length !== 1) continue; // tab panes: exactly one on
      const pane = kids[navIdx];
      const text = normWs(pane.textContent || "");
      if (!text) continue;
      if (isVisible(pane)) return false; // already on the right pane
      // hidden mobile/desktop twin of the visible pane? leave it hidden
      if (vis.some((v) => normWs(v.textContent || "").slice(0, 300) === text.slice(0, 300))) continue;
      if (switchPane(kids, pane, win)) return true;
    }
    scope = scope.parentElement;
  }
  return false;
}

// The generic carousel/scroller control. If the click lands on a button-like
// element that is either explicitly directional (next/prev/left/right in its
// class or aria-label) or a small glyph-only arrow, find the horizontally
// overflowing scroller it belongs to and page it in the control's direction —
// or, failing that, advance an active-item switcher (one visible slide whose
// same-class neighbour is display:none). `requireDir` restricts to explicitly
// directional controls (used to run those BEFORE disclosure toggling, so a
// "next slide" button never force-opens hidden slides instead of scrolling).
function scrollForControl(target: HTMLElement, doc: Document, requireDir: boolean): boolean {
  const win = doc.defaultView;
  if (!win) return false;
  // The click usually lands on an ICON inside the button, so resolve the
  // control as the OUTERMOST button-like ancestor within a few levels, and
  // read the direction from the WHOLE chain's classes/aria-labels (the
  // direction word may sit on any of them).
  const chain: HTMLElement[] = [];
  let cur: HTMLElement | null = target;
  for (let i = 0; cur && cur !== doc.body && i < 6; i++) {
    chain.push(cur);
    cur = cur.parentElement;
  }
  const found =
    [...chain].reverse().find((c) => c.tagName === "BUTTON" || c.getAttribute("role") === "button") ||
    chain.find((c) => win.getComputedStyle(c).cursor === "pointer") ||
    null;
  if (!found) return false;
  const cr = found.getBoundingClientRect();
  if (!(cr.width > 0.5 && cr.height > 0.5)) return false;
  const label = chain
    .slice(0, chain.indexOf(found) + 1) // target..button only — never outer layout wrappers
    .map((c) => `${c.getAttribute("class") || ""} ${c.getAttribute("aria-label") || ""}`)
    .join(" ")
    .toLowerCase();
  let dirHint = 0;
  if (/\b(right|next|forward)\b/.test(label)) dirHint = 1;
  else if (/\b(left|prev|previous|back)\b/.test(label)) dirHint = -1;
  if (requireDir && !dirHint) return false;
  if (!dirHint && !(normWs(found.textContent || "").length <= 2 && cr.width <= 80 && cr.height <= 80)) {
    return false; // non-directional AND not arrow-shaped: not a scroll control
  }
  let scope: HTMLElement | null = found.parentElement;
  for (let i = 0; scope && scope !== doc.body && i < 7; i++) {
    // (a) a horizontally overflowing container the control belongs to.
    // Native scrollers (overflow auto/scroll) qualify with any real overflow.
    // CLIPPED containers (overflow hidden/clip — transform-track carousels
    // whose scrollLeft is inert) qualify too, but need SUBSTANTIAL overflow
    // so a section that merely clips a decorative bleed is never hijacked;
    // they get normalised into real scrollers on demand.
    for (const c of Array.from(scope.querySelectorAll<HTMLElement>("*"))) {
      if (!(c instanceof win.HTMLElement)) continue;
      const ox = win.getComputedStyle(c).overflowX;
      const native = /auto|scroll/.test(ox);
      const clipped = /hidden|clip/.test(ox);
      if (!native && !clipped) continue;
      // Clipped boxes need SUBSTANTIAL overflow so a section that merely
      // clips a decorative bleed is never hijacked — EXCEPT when the control
      // is explicitly directional ("next"/"prev" names its intent), where a
      // modest real overflow is exactly what the arrow exists to reveal.
      const need = native ? 10 : dirHint ? 20 : Math.max(60, c.clientWidth * 0.15);
      if (c.scrollWidth <= c.clientWidth + need) continue;
      const r = c.getBoundingClientRect();
      if (r.height < 40 || r.width < 100) continue;
      if (cr.bottom < r.top - 150 || cr.top > r.bottom + 150) continue; // unrelated scroller
      if (c.contains(found)) {
        // in-flow content INSIDE the scroller isn't its control — unless it
        // sits pinned at an edge (overlay arrows)
        const nearEdge = cr.left <= r.left + r.width * 0.12 || cr.right >= r.right - r.width * 0.12;
        if (!nearEdge) continue;
      }
      if (!native) normalizeScroller(c, win);
      const dir = dirHint || ((cr.left + cr.right) / 2 < (r.left + r.right) / 2 ? -1 : 1);
      const max = c.scrollWidth - c.clientWidth;
      // wrap at the ends so an arrow never plays dead on the last slide
      let next = c.scrollLeft + dir * c.clientWidth * 0.9;
      if (dir > 0 && c.scrollLeft >= max - 2) next = 0;
      else if (dir < 0 && c.scrollLeft <= 2) next = max;
      // MEASURED like every other rung: instant scroll, then verify the
      // scroller actually moved. (behavior:"smooth" made the outcome async —
      // the synchronous read saw a zero delta — and an unverified `return
      // true` here ate the click even when the box refused to scroll.)
      const before = c.scrollLeft;
      c.scrollTo({ left: Math.max(0, Math.min(max, next)), behavior: "auto" });
      if (Math.abs(c.scrollLeft - before) > 1) return true;
      continue; // box didn't move — keep scanning candidates
    }
    // (b) active-item switcher: a visible slide whose like-for-like neighbour
    // in the travel direction is hidden (display, visibility OR opacity —
    // fade carousels count) — switch panes via the verified ladder instead of
    // guessing which convention the template uses.
    if (dirHint) {
      const act = Array.from(scope.querySelectorAll<HTMLElement>("*")).find((el) => {
        if (el.contains(found) || found.contains(el)) return false;
        const first = el.classList[0];
        const sib = (dirHint > 0 ? el.nextElementSibling : el.previousElementSibling) as HTMLElement | null;
        if (!first || !sib || !sib.classList.contains(first)) return false;
        if (!hasArea(el)) return false;
        const scs = win.getComputedStyle(sib);
        return scs.display === "none" || scs.visibility === "hidden" || parseFloat(scs.opacity) === 0;
      });
      if (act && act.parentElement) {
        const sib = (dirHint > 0 ? act.nextElementSibling : act.previousElementSibling) as HTMLElement;
        const first = act.classList[0];
        const group = Array.from(act.parentElement.children).filter(
          (k): k is HTMLElement => k instanceof win.HTMLElement && !!first && k.classList.contains(first),
        );
        if (switchPane(group, sib, win)) return true;
      }
    }
    scope = scope.parentElement;
  }
  return false;
}

function installInteractivity(doc: Document): void {
  const flagged = doc.documentElement as HTMLElement & { __auditWired?: boolean };
  if (flagged.__auditWired) return;
  flagged.__auditWired = true;

  // Snapshot CSS animates state changes (max-height slides, grid-template-rows
  // 0fr->1fr collapses) behind transitions. We toggle classes and measure the
  // result synchronously — mid-transition a freshly-opened panel still
  // measures 0px, so the open would be judged a failure and rolled back. The
  // snapshot is display-only: make every state change instant. (Keyframe
  // animations are left alone — some templates park resting visibility on
  // them.)
  const instant = doc.createElement("style");
  instant.setAttribute("data-audit-style", "1");
  // scroll-behavior:auto matters as much as transition:none — snapshot CSS
  // with smooth scrolling makes scrollLeft/scrollTo assignments ASYNC, so a
  // rung that scrolls and synchronously measures the outcome reads a zero
  // delta, judges itself failed and rolls back a scroll that would have
  // worked. Every state change instant, every outcome measurable in-line.
  instant.textContent = "* { transition: none !important; scroll-behavior: auto !important; }";
  (doc.head || doc.documentElement).appendChild(instant);

  doc.addEventListener(
    "click",
    (ev) => {
      const target = ev.target as HTMLElement | null;
      if (!target || typeof target.closest !== "function") return;
      // Every rung below VERIFIES its outcome and returns false when the page
      // didn't measurably react, so the click falls through the whole ladder
      // until something real happens — a broken convention never eats it.
      const tabBtn = target.closest<HTMLElement>('[data-tab],[role="tab"][aria-controls]');
      if (tabBtn && activateTab(tabBtn, doc)) {
        ev.preventDefault();
        return;
      }
      // Explicitly directional controls (next/prev/left/right) page their
      // carousel first — their surroundings can also look like a disclosure
      // and we don't want a "next slide" arrow force-opening hidden slides.
      if (scrollForControl(target, doc, true)) {
        ev.preventDefault();
        return;
      }
      // Anything interactive near a hidden content branch toggles it open
      // (explicit aria-controls/#href contract first, then the structural walk).
      if (toggleDisclosure(target, doc)) {
        ev.preventDefault();
        return;
      }
      // Convention-less tab bars: index-correlated sibling groups.
      if (indexTabSwitch(target, doc)) {
        ev.preventDefault();
        return;
      }
      // Unnamed glyph arrows fall back to geometry-only scrolling.
      if (scrollForControl(target, doc, false)) {
        ev.preventDefault();
        return;
      }
    },
    true,
  );

  // The site's JS marked out-of-range / inactive controls disabled at capture
  // time; with that JS gone they'd stay dead forever (a disabled button never
  // fires click). The snapshot is display-only, so re-enable ALL of them —
  // clicking a "prev" that was already at the start simply no-ops.
  for (const b of Array.from(
    doc.querySelectorAll<HTMLElement>('button[disabled],[aria-disabled="true"]'),
  )) {
    b.removeAttribute("disabled");
    b.removeAttribute("aria-disabled");
    for (const c of Array.from(b.classList)) {
      if (/disabled/i.test(c)) b.classList.remove(c);
    }
  }

  // Grab-to-drag horizontal scrolling: carousels/comparison tables scroll
  // natively but their JS arrow buttons are dead and overlay scrollbars give
  // no affordance — let the user just drag the content sideways.
  let drag: { el: HTMLElement; x: number; left: number; moved: boolean } | null = null;
  // Images/links are natively draggable; a native HTML5 drag session hijacks
  // the mouse and kills drag-to-scroll (press on card art, move — nothing).
  // The iframe is display-only, so native DnD has no use here: suppress it.
  doc.addEventListener("dragstart", (ev) => ev.preventDefault(), true);
  doc.addEventListener("mousedown", (ev) => {
    const win = doc.defaultView;
    if (!win) return;
    let el = ev.target as HTMLElement | null;
    while (el && el !== doc.body && typeof el.getBoundingClientRect === "function") {
      const ox = win.getComputedStyle(el).overflowX;
      const native = /auto|scroll/.test(ox);
      // Clipped (overflow:hidden) transform-track carousels become draggable
      // too — normalised into real scrollers on first grab. The substantial-
      // overflow guard + height cap keep page sections that merely clip a
      // decorative bleed from hijacking the press.
      const clipped =
        /hidden|clip/.test(ox) && el.getBoundingClientRect().height < 1500;
      const need = native ? 10 : Math.max(60, el.clientWidth * 0.15);
      if ((native || clipped) && el.scrollWidth > el.clientWidth + need) {
        if (!native) normalizeScroller(el, win);
        drag = { el, x: ev.clientX, left: el.scrollLeft, moved: false };
        // Prevent the press's default action (text-selection / native drag
        // start) — otherwise the browser's drag machinery captures the mouse
        // and our mousemove scrolling never runs.
        ev.preventDefault();
        return;
      }
      el = el.parentElement;
    }
  });
  doc.addEventListener("mousemove", (ev) => {
    if (!drag) return;
    if (!(ev.buttons & 1)) {
      drag = null;
      return;
    }
    const dx = ev.clientX - drag.x;
    if (!drag.moved && Math.abs(dx) < 5) return; // let plain clicks through
    drag.moved = true;
    drag.el.scrollLeft = drag.left - dx;
    ev.preventDefault();
  });
  doc.addEventListener("mouseup", () => {
    if (drag?.moved) {
      // swallow the click that follows a drag so links don't fire
      doc.addEventListener("click", (ce) => { ce.preventDefault(); ce.stopPropagation(); }, {
        capture: true,
        once: true,
      });
    }
    drag = null;
  });
}

// Does `clipper` (an overflow hidden/clip element) geometrically exclude
// `el`'s rect? Mirrors the ancestor-clip test inside isVisible() — keep in
// sync.
function clips(clipper: HTMLElement, el: HTMLElement, win: Window): boolean {
  const cs = win.getComputedStyle(clipper);
  if (!/hidden|clip/.test(cs.overflowY) && !/hidden|clip/.test(cs.overflowX)) return false;
  const r = el.getBoundingClientRect();
  const cr = clipper.getBoundingClientRect();
  return (
    r.bottom <= cr.top + 0.5 ||
    r.top >= cr.bottom - 0.5 ||
    r.right <= cr.left + 0.5 ||
    r.left >= cr.right - 0.5
  );
}

// ── why is this mark hidden? ──
// Classify the hiding mechanism with the SAME causes isVisible() measures,
// innermost first. The old finder only recognised zero-area roots, which
// silently skipped marks hidden by inherited visibility (parked sticky bars),
// opacity:0 fade states (FAQ answers) and partial overflow clamps ("see
// more" collapses, carousel viewports) — all of which keep full rects, so
// the stepper stepped to marks it could never show. Verified against the
// whole-corpus battery: every observed failure falls in one of these bins.
type HideCause = { kind: "area" | "style" | "clip"; root: HTMLElement };

function hideCause(el: HTMLElement, doc: Document): HideCause | null {
  const win = doc.defaultView;
  if (!win) return null;
  // 1. zero-area root: innermost collapsed element with a laid-out parent
  //    (display:none, max-height:0, 0fr grid track…)
  let cur: HTMLElement | null = el;
  while (cur && cur !== doc.body) {
    const r = cur.getBoundingClientRect();
    const pr = cur.parentElement?.getBoundingClientRect();
    if (!(r.width > 0.5 && r.height > 0.5) && pr && pr.width > 0.5 && pr.height > 0.5) {
      return { kind: "area", root: cur };
    }
    cur = cur.parentElement;
  }
  // 2. style hider: opacity:0 (does not inherit — the styled element IS the
  //    hider) or the visibility INTRODUCER (computed hidden here, parent
  //    visible — visibility inherits, so walk to where it starts)
  cur = el;
  while (cur && cur !== doc.body) {
    const cs = win.getComputedStyle(cur);
    if (parseFloat(cs.opacity) === 0) return { kind: "style", root: cur };
    if (cs.visibility === "hidden" || cs.visibility === "collapse") {
      const p: HTMLElement | null = cur.parentElement;
      const pv = p ? win.getComputedStyle(p).visibility : "visible";
      if (pv !== "hidden" && pv !== "collapse") return { kind: "style", root: cur };
    }
    cur = cur.parentElement;
  }
  // 3. overflow clipper whose box excludes the mark's rect (collapsed "see
  //    more" clamps, carousel viewports)
  cur = el.parentElement;
  let hops = 0;
  while (cur && cur !== doc.body && hops++ < 40) {
    if (clips(cur, el, win)) return { kind: "clip", root: cur };
    cur = cur.parentElement;
  }
  return null;
}

// A clipping ancestor excludes the mark. Horizontal exclusion is a carousel
// viewport: normalise it into a real scroller (transform tracks ignore
// scrollLeft) and page the mark into the box — the same primitive the arrow
// controls use. Vertical exclusion: try scrolling the box (overflow:hidden
// accepts programmatic scroll); if the geometry can't move, it is a
// collapsed-disclosure clamp (height/max-height smaller than the content) —
// open the clamp with exact-undo tagging. Returns whether THIS clipper no
// longer excludes the mark, so the caller's pass loop can move to the next
// mechanism or stop.
function unclip(el: HTMLElement, clipper: HTMLElement, win: Window & typeof globalThis): boolean {
  const pad = 8;
  const cr = clipper.getBoundingClientRect();
  let r = el.getBoundingClientRect();
  if (r.right <= cr.left + 0.5 || r.left >= cr.right - 0.5) {
    normalizeScroller(clipper, win);
    r = el.getBoundingClientRect(); // normalising reflows
    if (r.left < cr.left + pad) clipper.scrollLeft += r.left - cr.left - pad;
    else if (r.right > cr.right - pad) clipper.scrollLeft += r.right - cr.right + pad;
  }
  r = el.getBoundingClientRect();
  if (r.bottom <= cr.top + 0.5 || r.top >= cr.bottom - 0.5) {
    const before = clipper.scrollTop;
    if (r.top < cr.top + pad) clipper.scrollTop += r.top - cr.top - pad;
    else clipper.scrollTop += r.bottom - cr.bottom + pad;
    const after = el.getBoundingClientRect();
    if (after.bottom <= cr.top + 0.5 || after.top >= cr.bottom - 0.5) {
      clipper.scrollTop = before;
      // partial-collapse clamp: open it (tagged for exact undo)
      if (!clipper.hasAttribute("data-audit-forced")) {
        clipper.setAttribute("data-audit-prior", clipper.style.cssText);
        clipper.setAttribute("data-audit-forced", "1");
      }
      clipper.style.setProperty("height", "auto", "important");
      clipper.style.setProperty("max-height", "none", "important");
    }
  }
  return !clips(clipper, el, win);
}

// Open whatever hides a mark, driven by the MEASURED hiding cause:
//   area root  → tab pane / accordion ladder: <details>, the pane's own tab
//                button, sibling pane-group switch, generic disclosure, then
//                style forcing;
//   style root → visibility/opacity introducer (parked sticky bars, fade-in
//                FAQ answers): contract clicks if it has them, then relax
//                the styled chain — never the pane-group switch, because a
//                full-rect overlay is not one pane among siblings and
//                switching would hide real content;
//   clipper    → carousel viewport / "see more" clamp: scroll the mark into
//                the box, else open the clamp.
// Passes repeat because one mark can sit behind several mechanisms at once
// (a clamped list inside a hidden pane). Used when stepping to a mark inside
// collapsed UI.
function activateFor(el: HTMLElement, doc: Document): void {
  const win = doc.defaultView;
  if (!win) return;
  for (let pass = 0; pass < 6 && !isVisible(el); pass++) {
    const cause = hideCause(el, doc);
    if (!cause) break;
    const root = cause.root;
    // A rung "succeeding" is NOT the acceptance criterion. Duplicate pane ids
    // and twin renders let a contract react on the WRONG widget while the
    // mark stays hidden, and a lying rung used to `continue` its way through
    // all six passes without forceReveal ever running. The only progress that
    // counts is MEASURED: the mark became visible, or the hiding cause itself
    // changed. A rung whose local success moved neither falls through to the
    // next rung IN THE SAME PASS, terminating at forceReveal.
    const progressed = (): boolean => {
      if (isVisible(el)) return true;
      const now = hideCause(el, doc);
      return !now || now.root !== root || now.kind !== cause.kind;
    };
    if (cause.kind === "clip") {
      if (unclip(el, root, win) && progressed()) continue;
      // The box wouldn't scroll or open (or doing so changed nothing). Last
      // resort for a clip: stop it clipping at all — tagged for exact undo —
      // so the next pass meets the NEXT mechanism instead of re-fighting
      // this clipper forever.
      if (!root.hasAttribute("data-audit-forced")) {
        root.setAttribute("data-audit-prior", root.style.cssText);
        root.setAttribute("data-audit-forced", "1");
      }
      root.style.setProperty("overflow", "visible", "important");
      continue;
    }
    const det = root.closest("details");
    if (det && !det.open) {
      det.open = true;
      if (progressed()) continue;
    }
    // the pane's own tab button — resolved NEAREST to the pane, because pane
    // ids repeat across widget copies and mobile/desktop renders
    const paneBtn = root.id
      ? resolveNear(doc, `[data-tab="${root.id}"],[aria-controls="${root.id}"]`, root)
      : null;
    if (paneBtn && activateTab(paneBtn, doc) && progressed()) {
      continue;
    }
    // pane group: root sits among same-tag siblings with exactly one visible
    // (tab panes / slides) — SWITCH to it rather than stacking all panes open
    if (cause.kind === "area" && root.parentElement) {
      const kids = Array.from(root.parentElement.children).filter(
        (c): c is HTMLElement => c instanceof win.HTMLElement && c.tagName === root.tagName,
      );
      if (
        kids.length >= 2 &&
        kids.filter(isVisible).length === 1 &&
        switchPane(kids, root, win) &&
        progressed()
      ) {
        continue;
      }
    }
    // generic disclosure: root IS the hidden branch, its parent is visible —
    // same mechanism as clicking the widget's own header
    if (root.parentElement && revealParts(root.parentElement, [root], null, win) && progressed()) {
      continue;
    }
    forceReveal(el, doc); // relax every styled hider from the MARK up
    if (!progressed()) break; // nothing left that moves the cause
  }
  // Scroll-triggered sticky bars ship parked above the frame top (negative
  // top / translateY). After the reveal they measure visible, but a fixed
  // element never scrolls into the user's view — pull the bar back to the
  // top edge (tagged for exact undo).
  if (isVisible(el) && el.getBoundingClientRect().top < 0) {
    let cur: HTMLElement | null = el;
    while (cur && cur !== doc.body) {
      if (
        win.getComputedStyle(cur).position === "fixed" &&
        cur.getBoundingClientRect().top < 0
      ) {
        if (!cur.hasAttribute("data-audit-forced")) {
          cur.setAttribute("data-audit-prior", cur.style.cssText);
          cur.setAttribute("data-audit-forced", "1");
        }
        cur.style.setProperty("top", "0px", "important");
        cur.style.setProperty("transform", "none", "important");
        break;
      }
      cur = cur.parentElement;
    }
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
    // Run once per document: the DOM-ready poller below and the iframe's own
    // `load` event both land here, and a second pass would re-snapshot mark
    // styles (capturing dimmed inline CSS as "original" mid-selection).
    const indexed = doc.documentElement as HTMLElement & { __auditIndexed?: boolean };
    if (indexed.__auditIndexed) return;
    const els = Array.from(doc.querySelectorAll<HTMLElement>("mark[data-mention]"));
    if (!els.length) return; // about:blank / interim doc — wait for the real one
    indexed.__auditIndexed = true;
    // The page keeps its NATURAL state (tabs, accordions, read-mores as
    // captured) — the parent drives them interactively instead of forcing
    // everything open. Marks trapped in collapsed UI stay counted/steppable;
    // the stepper opens their tab/accordion on demand.
    installInteractivity(doc);
    const steppable = computeSteppable(els, doc);
    marksRef.current = els.map((el) => ({
      el,
      brand: el.getAttribute("data-brand") || "(unknown)",
      product: el.getAttribute("data-product") || "",
      css: el.style.cssText,
      steppable: steppable.has(el),
    }));
    const counts: Record<string, number> = {};
    const pCounts: Record<string, { count: number; brand: string }> = {};
    for (const m of marksRef.current) {
      if (!m.steppable) continue; // hidden duplicate render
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

  // Don't wait for the iframe `load` event to wire interactivity: with srcDoc
  // it only fires after EVERY subresource of the snapshot (live forbes.com
  // images, fonts, nested ad iframes) settles — one stalled request leaves
  // tabs/accordions/drag dead for minutes in a real browser even though the
  // page LOOKS rendered. Poll for the parsed DOM (readyState past "loading")
  // and initialise immediately; the onLoad prop stays as a fallback and the
  // once-per-document guard makes the double call harmless.
  React.useEffect(() => {
    if (!html) return;
    const t = window.setInterval(() => {
      const doc = iframeRef.current?.contentDocument;
      if (doc && doc.readyState !== "loading" && doc.querySelector("mark[data-mention]")) {
        window.clearInterval(t);
        onIframeLoad();
      }
    }, 100);
    return () => window.clearInterval(t);
  }, [html, onIframeLoad]);

  React.useEffect(() => () => roRef.current?.disconnect(), []);

  const matchesSel = React.useCallback(
    (m: MarkRef, sel: Selection) =>
      !!sel && (sel.kind === "brand" ? m.brand === sel.name : m.product === sel.name),
    [],
  );

  const selMarks = React.useMemo<MarkRef[]>(
    () =>
      selected
        ? marksRef.current.filter((m) => matchesSel(m, selected) && m.steppable)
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
      // If the mark sits inside a collapsed tab pane / accordion, open it via
      // the widget's own controls first (layout reflows synchronously).
      const doc = iframeRef.current.contentDocument;
      if (doc && !isVisible(current.el)) activateFor(current.el, doc);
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
