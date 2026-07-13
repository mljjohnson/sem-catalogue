"use client";

import React, { useEffect, useRef, useState } from "react";
import { useRouter, useSearchParams, usePathname } from "next/navigation";
import { NavBar } from "../page";
import "@ant-design/v5-patch-for-react-19";
import { Table, Card, Space, Spin, Tag, Tooltip, Typography, Modal, Button, Steps, Input, message, Popconfirm, Dropdown, Checkbox } from "antd";
import type { MenuProps } from "antd";
import type { ColumnsType } from "antd/es/table";
import { getApiBase } from "@/src/lib/api";
import {
  ExperimentOutlined,
  LinkOutlined,
  CheckCircleFilled,
  CloseCircleFilled,
  TableOutlined,
  BulbOutlined,
  ProfileOutlined,
  StarOutlined,
  RetweetOutlined,
  ClockCircleOutlined,
  DatabaseOutlined,
  ArrowLeftOutlined,
  RightOutlined,
  MobileOutlined,
  DesktopOutlined,
  BuildOutlined,
  CreditCardOutlined,
  VerticalAlignTopOutlined,
  SettingOutlined,
  CodeOutlined,
  ApartmentOutlined,
  PlayCircleFilled,
  BellOutlined,
  PictureOutlined,
  FontSizeOutlined,
  ReloadOutlined,
  DownOutlined,
  DeleteOutlined,
} from "@ant-design/icons";

const { Text } = Typography;


// Models available for cataloguing. Kept in sync with the review page's list —
// if/when these diverge, hoist to a shared module under `frontend/lib/`.
const MODEL_OPTIONS: Array<{ value: string; label: string }> = [
  { value: "gpt-5.5", label: "gpt-5.5" },
  { value: "gpt-5.4", label: "gpt-5.4" },
  { value: "gpt-5.4-mini", label: "gpt-5.4-mini" },
  { value: "gpt-4.1", label: "gpt-4.1 (default)" },
  { value: "gpt-4o", label: "gpt-4o" },
  { value: "gpt-4", label: "gpt-4" },
];

// ─── types ───────────────────────────────────────────────────────────────────

type LinkObj = {
  url: string;
  link_type: "internal" | "external" | "none";
  nofollow: boolean;
  follow: boolean;
};

type PhoneLinkObj = {
  phone_number: string;
  display_text: string;
  url: string;
  link_type: "external" | "none";
  nofollow: boolean;
  text: string;
};

type Card_ = {
  item_id: string;
  card_type: string;
  listing_section: string;
  carousel_rail_index: number;
  position: number;
  is_monetised: boolean;
  network: string;
  brand_name: string;
  product_name: string;
  superlative: string;
  star_rating: string;
  has_cta: boolean;
  cta_text: string;
  image_link: LinkObj;
  name_link: LinkObj;
  button_links: LinkObj[];
  phone_links: PhoneLinkObj[];
  other_links: LinkObj[];
  has_promotion: boolean;
  promotion_text: string;
  is_image_only?: boolean;
  is_text_only?: boolean;
  is_most_popular?: boolean;
};

type ValidationIssue = {
  type?: string;
  description?: string;
  approximate_location?: string;
  card_index?: number;
  field?: string;
  expected?: string;
  got?: string;
  evidence?: string;
  issue?: string;
};

type Validation = {
  status?: "queued" | "running" | "complete" | "failed";
  verdict?: "pass" | "issues_found" | "fail";
  summary?: string;
  unreadable?: boolean;
  missing_widgets?: ValidationIssue[];
  extra_cards?: ValidationIssue[];
  field_issues?: ValidationIssue[];
  confidence?: number;
  model?: string;
  validated_at?: string;
  duration_ms?: number;
  total_tokens?: number;
  error?: string;
};

type Run = {
  id: number;
  url: string;
  run_at: string;
  model_name: string;
  contexts_sent: number;
  cards_returned: number;
  cards: Card_[];
  validation?: Validation | null;
  debug: Record<string, unknown>;
};

// ─── widget config ────────────────────────────────────────────────────────────

const WIDGET_CONFIG: Record<
  string,
  { label: string; color: string; bg: string; border: string; icon: React.ReactNode }
> = {
  product_card:      { label: "Product Card",      color: "#16a34a", bg: "#f0fdf4", border: "#bbf7d0", icon: <ProfileOutlined /> },
  table_widget:      { label: "Tables",             color: "#2563eb", bg: "#eff6ff", border: "#bfdbfe", icon: <TableOutlined /> },
  carousel_card:     { label: "Carousel Card",      color: "#7c3aed", bg: "#f5f3ff", border: "#ddd6fe", icon: <RetweetOutlined /> },
  fpo:               { label: "FPO",                color: "#d97706", bg: "#fffbeb", border: "#fde68a", icon: <StarOutlined /> },
  credit_card_fpo:   { label: "Credit Card FPO",    color: "#ea580c", bg: "#fff7ed", border: "#fed7aa", icon: <CreditCardOutlined /> },
  sticky_header:     { label: "Sticky Header",       color: "#0f766e", bg: "#f0fdfa", border: "#99f6e4", icon: <VerticalAlignTopOutlined /> },
  cta_builder:       { label: "CTA Builder",        color: "#64748b", bg: "#f8fafc", border: "#e2e8f0", icon: <BuildOutlined /> },
  header_cta:        { label: "Header CTA",         color: "#9333ea", bg: "#faf5ff", border: "#e9d5ff", icon: <BuildOutlined /> },
};

const WIDGET_ORDER = [
  "sticky_header", "header_cta", "product_card", "table_widget",
  "carousel_card", "fpo", "credit_card_fpo", "cta_builder",
];

// All table_widget variants render visually as the same product set (the LLM
// classifies separately for mobile / desktop / responsive layouts, but it's
// the same input data). Treat them all as table_widget for display, deduped
// by item_id.
const TABLE_WIDGET_VARIANTS = new Set(["table_widget", "table_widget_mob", "table_widget_desk"]);

// ─── helpers ──────────────────────────────────────────────────────────────────

function formatTs(iso: string) {
  try {
    // Backend timestamps are UTC from datetime.utcnow().isoformat() — no 'Z'
    // suffix. Without it, browsers treat the string as local time. Append 'Z'
    // so the Date constructor parses it as UTC and converts to local time.
    const utc = iso.endsWith("Z") || iso.includes("+") ? iso : iso + "Z";
    return new Date(utc).toLocaleString("en-GB", {
      day: "2-digit", month: "short", year: "numeric", hour: "2-digit", minute: "2-digit",
    });
  } catch { return iso; }
}

function urlLabel(url: string) {
  try {
    const u = new URL(url);
    return u.hostname.replace(/^www\./, "") + u.pathname;
  } catch { return url; }
}

function cardsByType(cards: Card_[]) {
  const map: Record<string, Card_[]> = {};
  // Track item_ids already added to the consolidated "table_widget" bucket so
  // mobile + desktop renders of the same row don't both show up.
  const seenTableItemIds = new Set<string>();
  for (const c of cards) {
    if (TABLE_WIDGET_VARIANTS.has(c.card_type)) {
      const key = (c.item_id || `${c.brand_name}|${c.product_name}|${c.position}`).toLowerCase();
      if (seenTableItemIds.has(key)) continue;
      seenTableItemIds.add(key);
      (map["table_widget"] ??= []).push(c);
    } else {
      (map[c.card_type] ??= []).push(c);
    }
  }
  return map;
}

function countLinks(cards: Card_[]) {
  let image = 0, name = 0, button = 0, phone = 0, other = 0;
  for (const c of cards) {
    if (c.image_link?.url) image++;
    if (c.name_link?.url) name++;
    button += (c.button_links || []).filter((l) => l?.url).length;
    phone += (c.phone_links || []).filter((l) => l?.url || l?.phone_number).length;
    other += (c.other_links || []).filter((l) => l?.url).length;
  }
  return { image, name, button, phone, other, total: image + name + button + phone + other };
}

// ─── shared cell components ───────────────────────────────────────────────────

function AffiliateLink({ url, label }: { url?: string; label: string }) {
  if (!url) return <Text type="secondary" style={{ fontSize: 11 }}>—</Text>;
  return (
    <Tooltip title={<span style={{ wordBreak: "break-all", display: "block", maxWidth: 480 }}>{url}</span>}>
      <a href={url} target="_blank" rel="noreferrer" style={{ fontSize: 11, color: "#1677ff", whiteSpace: "nowrap" }}>
        <LinkOutlined style={{ marginRight: 4 }} />{label}
      </a>
    </Tooltip>
  );
}

function NofollowBadge({ nofollow, type }: { nofollow: boolean; type: string }) {
  if (type === "internal" && nofollow)
    return <Tag style={{ fontSize: 10, marginLeft: 3, background: "#fff1f0", borderColor: "#ff4d4f", color: "#a8071a" }}>⚠ internal+nofollow</Tag>;
  if (type === "external" && !nofollow)
    return <Tag style={{ fontSize: 10, marginLeft: 3, background: "#fff1f0", borderColor: "#ffa39e", color: "#cf1322" }}>⚠ no nofollow</Tag>;
  return null;
}

// ─── image-only chip ──────────────────────────────────────────────────────────

function ImageOnlyChip() {
  return (
    <Tooltip title="Image-only data-ecom-product node — wraps an <img> with no separate CTA, used for image-click tracking inside this widget">
      <Tag style={{
        fontSize: 9, margin: 0, padding: "0 5px", lineHeight: "16px",
        borderColor: "#fbcfe8", background: "#fdf2f8", color: "#db2777",
        display: "inline-flex", alignItems: "center", gap: 3,
      }}>
        <PictureOutlined /> image-only
      </Tag>
    </Tooltip>
  );
}

// ─── image-only count badge (widget header) ──────────────────────────────────

function ImageOnlyCount({ cards }: { cards: Card_[] }) {
  const n = cards.filter((c) => c.is_image_only).length;
  if (n === 0) return null;
  return (
    <Tooltip title={`${n} image-only wrapper node${n === 1 ? "" : "s"} in this widget`}>
      <Tag style={{
        fontSize: 9, margin: 0, padding: "0 5px", lineHeight: "16px",
        borderColor: "#fbcfe8", background: "#fdf2f8", color: "#db2777",
        display: "inline-flex", alignItems: "center", gap: 3, fontWeight: 500,
      }}>
        <PictureOutlined /> {n} image-only
      </Tag>
    </Tooltip>
  );
}

// ─── text-only chip ───────────────────────────────────────────────────────────

function TextOnlyChip() {
  return (
    <Tooltip title="Text-only data-ecom-product node — anchor wraps the product name with no image or CTA, used for name-click tracking inside this widget">
      <Tag style={{
        fontSize: 9, margin: 0, padding: "0 5px", lineHeight: "16px",
        borderColor: "#bae6fd", background: "#f0f9ff", color: "#0369a1",
        display: "inline-flex", alignItems: "center", gap: 3,
      }}>
        <FontSizeOutlined /> text-only
      </Tag>
    </Tooltip>
  );
}

function TextOnlyCount({ cards }: { cards: Card_[] }) {
  const n = cards.filter((c) => c.is_text_only).length;
  if (n === 0) return null;
  return (
    <Tooltip title={`${n} text-only (name-link) wrapper node${n === 1 ? "" : "s"} in this widget`}>
      <Tag style={{
        fontSize: 9, margin: 0, padding: "0 5px", lineHeight: "16px",
        borderColor: "#bae6fd", background: "#f0f9ff", color: "#0369a1",
        display: "inline-flex", alignItems: "center", gap: 3, fontWeight: 500,
      }}>
        <FontSizeOutlined /> {n} text-only
      </Tag>
    </Tooltip>
  );
}

function MostPopularChip() {
  return (
    <Tooltip title="Sits inside a Forbes .popular-widget — editorial 'Most Popular' emphasis">
      <Tag style={{
        fontSize: 9, margin: 0, padding: "0 5px", lineHeight: "16px",
        borderColor: "#fcd34d", background: "#fffbeb", color: "#92400e",
        display: "inline-flex", alignItems: "center", gap: 3, fontWeight: 600,
      }}>
        ★ Most Popular
      </Tag>
    </Tooltip>
  );
}

// ─── cards table ──────────────────────────────────────────────────────────────

const TooltipHeader = ({ label, tip }: { label: string; tip: React.ReactNode }) => (
  <Tooltip title={<div style={{ fontSize: 11, lineHeight: 1.5 }}>{tip}</div>}>
    <span style={{ borderBottom: "1px dotted #94a3b8", cursor: "help" }}>{label}</span>
  </Tooltip>
);

function CardsTable({ cards }: { cards: Card_[] }) {
  const cols: ColumnsType<Card_> = [
    {
      title: (
        <TooltipHeader label="Pos" tip={
          <>
            <div style={{ fontWeight: 600, marginBottom: 4 }}>Position within widget</div>
            <code>#N</code> — DOM order inside the widget (1-based, per widget type).<br />
            <code>rR·N</code> — carousel rail R, slot N (1-based).
            <div style={{ marginTop: 4, opacity: 0.85 }}>
              Chips below position:<br />
              <span style={{ color: "#db2777" }}>image-only</span> = node&apos;s only real <code>&lt;a href&gt;</code> wraps an <code>&lt;img&gt;</code><br />
              <span style={{ color: "#0369a1" }}>text-only</span> = node&apos;s only real <code>&lt;a href&gt;</code> is a name/text link
            </div>
          </>
        } />
      ),
      width: 80,
      align: "center",
      render: (_, r) => (
        <div style={{ display: "inline-flex", flexDirection: "column", alignItems: "center", gap: 2 }}>
          <span style={{ fontSize: 11, fontFamily: "monospace", color: "#64748b" }}>
            {r.carousel_rail_index > 0 ? `r${r.carousel_rail_index}·${r.position}` : `#${r.position}`}
          </span>
          {r.is_image_only && <ImageOnlyChip />}
          {r.is_text_only && <TextOnlyChip />}
          {r.is_most_popular && <MostPopularChip />}
        </div>
      ),
    },
    {
      title: (
        <TooltipHeader label="Brand" tip={
          <>
            <div style={{ fontWeight: 600, marginBottom: 4 }}>Manufacturer / company</div>
            Derived from <code>item_name</code> in the data-ecom-product JSON. The raw <code>itemBrand</code> field is often the affiliate network (Impact / Awin / CJ etc.) so the LLM splits the brand out of the full product name.
          </>
        } />
      ),
      dataIndex: "brand_name",
      width: 130,
      render: (v: string) => <span style={{ fontWeight: 500, fontSize: 12 }}>{v || "—"}</span>,
    },
    {
      title: (
        <TooltipHeader label="Product" tip={
          <>
            <div style={{ fontWeight: 600, marginBottom: 4 }}>Model / SKU</div>
            The model portion of the full product name (after the brand is split off). Example: &quot;Phonak Audéo Sphere Infinio&quot; → product = &quot;Audéo Sphere Infinio&quot;.
          </>
        } />
      ),
      dataIndex: "product_name",
      width: 220,
      render: (v: string) => <span style={{ fontSize: 12, color: "#1677ff", fontWeight: 500 }}>{v || "—"}</span>,
    },
    {
      title: (
        <TooltipHeader label="Product ID" tip={
          <>
            <div style={{ fontWeight: 600, marginBottom: 4 }}>data-ecom-product itemId</div>
            Pulled directly from the <code>itemId</code> field of the JSON in the <code>data-ecom-product</code> attribute. Falls back to <code>itemName</code> if itemId is empty.
          </>
        } />
      ),
      dataIndex: "item_id",
      width: 110,
      render: (v: string) =>
        v ? <Text copyable style={{ fontSize: 11, fontFamily: "monospace" }}>{v}</Text>
          : <Text type="secondary" style={{ fontSize: 11 }}>—</Text>,
    },
    {
      title: (
        <TooltipHeader label="Superlative" tip={
          <>
            <div style={{ fontWeight: 600, marginBottom: 4 }}>Badge / accolade text</div>
            Text from a nearby badge or pill element (class containing <code>badge</code>, <code>pill</code>, <code>tag</code>, <code>superlative</code>, <code>most-popular</code>, <code>best-for</code>). Examples: &quot;Most Popular&quot;, &quot;Best Overall&quot;, &quot;Best For Versatility&quot;.
          </>
        } />
      ),
      dataIndex: "superlative",
      render: (v: string) =>
        v ? <span style={{ fontSize: 11, color: "#595959" }}>{v}</span>
          : <Text type="secondary" style={{ fontSize: 11 }}>—</Text>,
    },
    {
      title: (
        <TooltipHeader label="Rating" tip={
          <>
            <div style={{ fontWeight: 600, marginBottom: 4 }}>Star rating</div>
            From the <code>starRating</code> field of the data-ecom-product JSON. Empty when not provided.
          </>
        } />
      ),
      dataIndex: "star_rating",
      width: 65,
      align: "center",
      render: (v: string) =>
        v ? <span style={{ fontSize: 12 }}>⭐ {v}</span>
          : <Text type="secondary" style={{ fontSize: 11 }}>—</Text>,
    },
    {
      title: (
        <TooltipHeader label="Network" tip={
          <>
            <div style={{ fontWeight: 600, marginBottom: 4 }}>Affiliate network</div>
            Restricted to one of: Rakuten, Impact, CJ, Fintel, Tune, Short.io. Set only when the <code>affiliation</code> field in the data-ecom-product JSON matches one of these networks; otherwise blank.
          </>
        } />
      ),
      dataIndex: "network",
      width: 90,
      align: "center",
      render: (v: string) =>
        v ? <Tag style={{ fontSize: 10, color: "#0369a1", background: "#f0f9ff", borderColor: "#bae6fd" }}>{v}</Tag>
          : <Text type="secondary" style={{ fontSize: 11 }}>—</Text>,
    },
    {
      title: (
        <TooltipHeader label="CTA" tip={
          <>
            <div style={{ fontWeight: 600, marginBottom: 4 }}>Primary CTA text</div>
            Text shown on the primary call-to-action button (e.g. &quot;Learn More&quot;, &quot;Shop Now&quot;, &quot;View Rates&quot;). The corresponding URLs live in the <b>Buttons</b> column.
          </>
        } />
      ),
      width: 110,
      render: (_, r) =>
        r.has_cta
          ? <span style={{ fontSize: 11, fontWeight: 500 }}>{r.cta_text || "—"}</span>
          : <Text type="secondary" style={{ fontSize: 11, fontStyle: "italic" }}>No CTA</Text>,
    },
    {
      title: (
        <TooltipHeader label="Image" tip={
          <>
            <div style={{ fontWeight: 600, marginBottom: 4 }}>Image link (single)</div>
            The first anchor with <code>data-link-placement=&quot;image link&quot;</code>, OR (fallback) an anchor that wraps an <code>&lt;img&gt;</code> with no other text content.
            <div style={{ marginTop: 4, opacity: 0.85 }}>
              Only the FIRST match populates this slot. If a node has multiple image anchors, the second and beyond cascade into <b>Other</b>.
            </div>
          </>
        } />
      ),
      width: 80,
      render: (_, r) => {
        const l = r.image_link;
        if (!l?.url) return <Text type="secondary" style={{ fontSize: 11 }}>—</Text>;
        return (
          <div>
            <AffiliateLink url={l.url} label="Open" />
            <NofollowBadge nofollow={l.nofollow} type={l.link_type} />
          </div>
        );
      },
    },
    {
      title: (
        <TooltipHeader label="Name" tip={
          <>
            <div style={{ fontWeight: 600, marginBottom: 4 }}>Name / title link (single)</div>
            First anchor inside any of:
            <ul style={{ margin: "4px 0 0 16px", padding: 0 }}>
              <li>An ancestor with class containing <code>product-name</code>, <code>product-card-title</code>, <code>product-title</code>, <code>card-title</code>, <code>listing-title</code>, <code>item-title</code>, <code>brand-name</code>, <code>er-card-brand-name</code>, or <code>mkpl-product-name</code></li>
              <li>A heading element <code>&lt;h1&gt;</code>–<code>&lt;h6&gt;</code> (Forbes uses <code>&lt;h3&gt;&lt;a&gt;…&lt;/a&gt;&lt;/h3&gt;</code> for product titles)</li>
            </ul>
            <div style={{ marginTop: 4, opacity: 0.85 }}>
              Only the FIRST match populates this slot. If a node has multiple name anchors, the second and beyond cascade into <b>Other</b>.
            </div>
            <div style={{ marginTop: 4, opacity: 0.85 }}>
              Special case: when Forbes mistags a title anchor with <code>data-link-placement=&quot;Image Link&quot;</code> but the anchor wraps text (no <code>&lt;img&gt;</code>), it&apos;s rerouted here.
            </div>
          </>
        } />
      ),
      width: 80,
      render: (_, r) => {
        const l = r.name_link;
        if (!l?.url) return <Text type="secondary" style={{ fontSize: 11 }}>—</Text>;
        return (
          <div>
            <AffiliateLink url={l.url} label="Open" />
            <NofollowBadge nofollow={l.nofollow} type={l.link_type} />
          </div>
        );
      },
    },
    {
      title: (
        <TooltipHeader label="Buttons" tip={
          <>
            <div style={{ fontWeight: 600, marginBottom: 4 }}>Actual CTA buttons (array)</div>
            An anchor qualifies via EITHER:
            <ul style={{ margin: "4px 0 0 16px", padding: 0 }}>
              <li><code>data-link-placement=&quot;button link&quot;</code> — explicit Forbes tag (carousel cards, FPO, sticky-header)</li>
              <li>Text matches a CTA-verb (case-insensitive): Shop / Shop Now / Learn More / View More/Rates/Deal/Details/Plans/Offer/Prices / Apply / Apply Now / Compare / Compare Rates/Plans / Go to Site / See Details/More/Rates/Plans / Read Review / Get Started/Quote/Deal / Try Now/Free / Sign Up / Join / Subscribe / Buy / Order / Book / Claim / Start / Check Price/Availability / Find Out More / Explore / Continue / Register / Free Trial / Free Quote / Request Quote / On &lt;Brand&gt;&apos;s Website. Needed because table cells render CTAs as plain text without the placement tag.</li>
            </ul>
            <div style={{ marginTop: 4, opacity: 0.85 }}>
              ALL matches are kept (this column is an array). Order is DOM order; primary CTA is #1, secondary is #2, etc.
            </div>
            <div style={{ marginTop: 4, opacity: 0.85 }}>
              Image-wrapping anchors, product-name anchors, and any other text/CTA-shaped link not matching the rules above goes into <b>Other</b>.
            </div>
          </>
        } />
      ),
      width: 200,
      render: (_, r) => {
        const links = r.button_links || [];
        if (links.length === 0) return <Text type="secondary" style={{ fontSize: 11 }}>—</Text>;
        return (
          <div style={{ display: "flex", flexDirection: "column", gap: 4 }}>
            {links.map((l, i) => (
              <div key={i}>
                <AffiliateLink url={l.url} label={links.length > 1 ? `#${i + 1}` : "Open"} />
                {l.url && <NofollowBadge nofollow={l.nofollow} type={l.link_type} />}
              </div>
            ))}
          </div>
        );
      },
    },
    {
      title: (
        <TooltipHeader label="Phone" tip={
          <>
            <div style={{ fontWeight: 600, marginBottom: 4 }}>Phone / call CTAs (array)</div>
            Anchors with <code>href=&quot;tel:…&quot;</code> — call-to-action links that dial a number.
            <div style={{ marginTop: 4, opacity: 0.85 }}>
              Each entry captures:
              <ul style={{ margin: "2px 0 0 16px", padding: 0 }}>
                <li><b>phone_number</b> — from <code>data-ecom-telephone.originalNumber</code>, or the raw <code>tel:</code> href</li>
                <li><b>url</b> — affiliate tracking URL from <code>data-url</code> if present, otherwise the raw <code>tel:</code> href</li>
                <li><b>display_text</b> — visible anchor label (formatted number or CTA copy)</li>
              </ul>
            </div>
            <div style={{ marginTop: 4, opacity: 0.85 }}>
              A phone CTA with a <code>data-url</code> affiliate tracking URL counts as <b>monetised</b>.
            </div>
          </>
        } />
      ),
      width: 130,
      render: (_, r) => {
        const links = (r.phone_links || []);
        if (links.length === 0) return <Text type="secondary" style={{ fontSize: 11 }}>—</Text>;
        return (
          <div style={{ display: "flex", flexDirection: "column", gap: 4 }}>
            {links.map((l, i) => (
              <div key={i} style={{ display: "flex", flexDirection: "column", gap: 2 }}>
                <Text style={{ fontSize: 11, fontVariantNumeric: "tabular-nums" }}>
                  {l.phone_number || l.display_text || "—"}
                </Text>
                {l.url && l.url !== `tel:${l.phone_number}` && (
                  <AffiliateLink url={l.url} label={links.length > 1 ? `#${i + 1}` : "Tracking"} />
                )}
              </div>
            ))}
          </div>
        );
      },
    },
    {
      title: (
        <TooltipHeader label="Other" tip={
          <>
            <div style={{ fontWeight: 600, marginBottom: 4 }}>Catch-all links (array)</div>
            Any anchor with a real href that did NOT land in the Image, Name, Buttons, or Phone slots. ALL matches are kept (array, in DOM order).
            <div style={{ marginTop: 4, opacity: 0.85 }}>
              Includes:
              <ul style={{ margin: "2px 0 0 16px", padding: 0 }}>
                <li>Secondary image anchors (when a node has more than one — only the first goes to Image)</li>
                <li>Secondary name anchors (only the first goes to Name)</li>
                <li>Non-CTA text links that don&apos;t match the Buttons rules</li>
                <li>Unknown link patterns we want to surface rather than silently drop</li>
              </ul>
            </div>
            <div style={{ marginTop: 4, opacity: 0.85 }}>
              Excluded only: pure <code>#fragment</code> jump links.
            </div>
          </>
        } />
      ),
      width: 100,
      render: (_, r) => {
        const links = r.other_links || [];
        if (links.length === 0) return <Text type="secondary" style={{ fontSize: 11 }}>—</Text>;
        return (
          <div style={{ display: "flex", flexDirection: "column", gap: 4 }}>
            {links.map((l, i) => (
              <AffiliateLink key={i} url={l.url} label={`#${i + 1}`} />
            ))}
          </div>
        );
      },
    },
    {
      title: (
        <TooltipHeader label="Monetised" tip={
          <>
            <div style={{ fontWeight: 600, marginBottom: 4 }}>Affiliate-monetised flag</div>
            <span style={{ color: "#16a34a" }}>✓</span> when ANY of <code>button_links[*].link_type</code>, <code>image_link.link_type</code>, <code>name_link.link_type</code>, or <code>phone_links[*].link_type</code> is <code>external</code> — i.e. a primary product anchor (button, image, name, or phone CTA with an affiliate tracking URL) points off-Forbes. <code>other_links</code> is intentionally excluded so editorial in-body links don&apos;t flip a card to monetised.
          </>
        } />
      ),
      dataIndex: "is_monetised",
      width: 82,
      align: "center",
      render: (v: boolean) =>
        v ? <CheckCircleFilled style={{ color: "#16a34a", fontSize: 14 }} />
          : <CloseCircleFilled style={{ color: "#e2e8f0", fontSize: 14 }} />,
    },
    {
      title: (
        <TooltipHeader label="Promo" tip={
          <>
            <div style={{ fontWeight: 600, marginBottom: 4 }}>Limited-time offer / promotion</div>
            Set when the card surface displays explicit promo text (LTO copy, discount, free trial). Hover the badge to read the captured text.
          </>
        } />
      ),
      width: 160,
      render: (_, r) =>
        r.has_promotion && r.promotion_text
          ? <Tooltip title={r.promotion_text}><Tag style={{ fontSize: 10, background: "#fff7ed", borderColor: "#fed7aa", color: "#b45309" }}>🏷 Promo</Tag></Tooltip>
          : <Text type="secondary" style={{ fontSize: 11 }}>—</Text>,
    },
  ];

  return (
    <Table<Card_>
      dataSource={cards}
      columns={cols}
      rowKey={(card) => `${card.card_type}|${card.position}|${card.item_id}|${card.brand_name}|${card.product_name}`}
      size="small"
      pagination={false}
    />
  );
}

// ─── type pills (list view) ───────────────────────────────────────────────────

function TypePills({ cards }: { cards: Card_[] }) {
  const byType = cardsByType(cards);
  return (
    <div style={{ display: "flex", gap: 5, flexWrap: "wrap" }}>
      {WIDGET_ORDER.filter((t) => byType[t]?.length).map((t) => {
        const cfg = WIDGET_CONFIG[t];
        return (
          <span key={t} style={{
            display: "inline-flex", alignItems: "center", gap: 4, fontSize: 11,
            color: cfg.color, background: cfg.bg, border: `1px solid ${cfg.border}`,
            borderRadius: 6, padding: "1px 7px", whiteSpace: "nowrap",
          }}>
            {cfg.icon}
            <span style={{ fontWeight: 600 }}>{byType[t].length}</span>
            {cfg.label}
          </span>
        );
      })}
    </div>
  );
}

// ─── list view row ────────────────────────────────────────────────────────────

function RunListItem({ run, index, onClick, onDelete }: { run: Run; index: number; onClick: () => void; onDelete: () => void }) {
  const [hovered, setHovered] = useState(false);
  const status = (run.debug as { status?: string } | undefined)?.status;
  const isPending = status === "pending" || status === "running";
  const isFailed = status === "failed";
  const isRedirected = status === "redirected";
  const isUnreachable = status === "unreachable";
  const redirectInfo = run.debug as { redirect_status?: number; redirect_location?: string; http_status?: number } | undefined;
  // S3 archive ACCESS error (distinct from a normal miss): the run still
  // completed via the ScrapingBee fallback, but the archive path was degraded
  // (expired creds / AccessDenied). Flag it so a credential outage isn't
  // invisible behind an otherwise-green run. (task #22)
  const archiveInfo = run.debug as { archive_status?: string; archive_error?: string } | undefined;
  const archiveErrored = archiveInfo?.archive_status === "error";
  return (
    <div
      role="button"
      tabIndex={0}
      onClick={onClick}
      onKeyDown={(e) => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); onClick(); } }}
      onMouseEnter={() => setHovered(true)}
      onMouseLeave={() => setHovered(false)}
      style={{
        display: "flex", alignItems: "center", gap: 16, width: "100%", textAlign: "left",
        background: hovered ? "#f8fafc" : "#fff",
        border: `1px solid ${hovered ? "#c7d2fe" : "#e8ecf0"}`,
        borderRadius: 12, padding: "16px 18px", marginBottom: 10, cursor: "pointer",
        transition: "all 0.12s ease",
        boxShadow: hovered ? "0 2px 8px rgba(99,102,241,0.08)" : "0 1px 3px rgba(0,0,0,0.04)",
      }}
    >
      <div style={{
        flexShrink: 0, width: 32, height: 32, borderRadius: 8,
        background: hovered ? "#eef2ff" : "#f1f5f9",
        display: "flex", alignItems: "center", justifyContent: "center",
        fontSize: 12, fontWeight: 700, color: hovered ? "#6366f1" : "#94a3b8",
        transition: "all 0.12s ease",
      }}>
        {index + 1}
      </div>
      <div style={{ flex: 1, minWidth: 0 }}>
        <div style={{
          fontFamily: "var(--font-geist-mono)", fontSize: 13, fontWeight: 600,
          color: "#0f172a", marginBottom: 6, overflow: "hidden",
          textOverflow: "ellipsis", whiteSpace: "nowrap",
        }}>
          {urlLabel(run.url)}
          {isPending && (
            <Tag style={{ marginLeft: 8, fontSize: 10, padding: "0 7px", lineHeight: "16px",
              background: "#eef2ff", borderColor: "#c7d2fe", color: "#4338ca", fontWeight: 600 }}>
              <Spin size="small" style={{ marginRight: 4 }} />{status === "running" ? "Running…" : "Queued…"}
            </Tag>
          )}
          {isFailed && (
            <Tag style={{ marginLeft: 8, fontSize: 10, padding: "0 7px", lineHeight: "16px",
              background: "#fef2f2", borderColor: "#fecaca", color: "#b91c1c", fontWeight: 600 }}>
              Failed
            </Tag>
          )}
          {isRedirected && (
            <Tooltip title={redirectInfo?.redirect_location || ""}>
              <Tag style={{ marginLeft: 8, fontSize: 10, padding: "0 7px", lineHeight: "16px",
                background: "#fffbeb", borderColor: "#fde68a", color: "#b45309", fontWeight: 700 }}>
                {redirectInfo?.redirect_status || "3xx"} REDIRECT
              </Tag>
            </Tooltip>
          )}
          {isUnreachable && (
            <Tag style={{ marginLeft: 8, fontSize: 10, padding: "0 7px", lineHeight: "16px",
              background: "#fff1f0", borderColor: "#ffa39e", color: "#cf1322", fontWeight: 700 }}>
              {redirectInfo?.http_status || "4xx"} UNREACHABLE
            </Tag>
          )}
          {archiveErrored && (
            <Tooltip title={`S3 archive inaccessible${archiveInfo?.archive_error ? ` (${archiveInfo.archive_error})` : ""} — used ScrapingBee fallback. Check AWS credentials/KMS.`}>
              <Tag style={{ marginLeft: 8, fontSize: 10, padding: "0 7px", lineHeight: "16px",
                background: "#fff7e6", borderColor: "#ffd591", color: "#d46b08", fontWeight: 700, cursor: "help" }}>
                ARCHIVE ERR
              </Tag>
            </Tooltip>
          )}
        </div>
        <TypePills cards={run.cards} />
        <div style={{ marginTop: 7, display: "flex", alignItems: "center", gap: 14, flexWrap: "wrap" }}>
          <span style={{ fontSize: 11, color: "#94a3b8", display: "inline-flex", alignItems: "center", gap: 3 }}>
            <ClockCircleOutlined style={{ fontSize: 10 }} />{formatTs(run.run_at)}
          </span>
          {run.model_name && (
            <span style={{ fontSize: 11, color: "#94a3b8", display: "inline-flex", alignItems: "center", gap: 3 }}>
              <ExperimentOutlined style={{ fontSize: 10 }} />{run.model_name}
            </span>
          )}
          <span style={{ fontSize: 11, color: "#94a3b8", display: "inline-flex", alignItems: "center", gap: 3 }}>
            <DatabaseOutlined style={{ fontSize: 10 }} />{run.contexts_sent} contexts → {run.cards_returned} cards
          </span>
          <Tooltip title={(() => {
            const c = countLinks(run.cards);
            return `image: ${c.image} · name: ${c.name} · button: ${c.button} · other: ${c.other}`;
          })()}>
            <span style={{ fontSize: 11, color: "#94a3b8", display: "inline-flex", alignItems: "center", gap: 3, borderBottom: "1px dotted #cbd5e1", cursor: "help" }}>
              <LinkOutlined style={{ fontSize: 10 }} />{countLinks(run.cards).total} links
            </span>
          </Tooltip>
        </div>
      </div>
      <Popconfirm
        title="Delete this run?"
        description="This permanently removes the run and its cards from the database."
        okText="Delete"
        okButtonProps={{ danger: true }}
        cancelText="Cancel"
        onConfirm={(e) => { e?.stopPropagation(); onDelete(); }}
        onCancel={(e) => e?.stopPropagation()}
      >
        <Button
          type="text"
          size="small"
          icon={<DeleteOutlined />}
          aria-label="Delete run"
          onClick={(e) => e.stopPropagation()}
          style={{
            flexShrink: 0,
            color: hovered ? "#dc2626" : "#cbd5e1",
            transition: "color 0.12s ease",
          }}
        />
      </Popconfirm>
      <RightOutlined style={{ flexShrink: 0, fontSize: 12, color: hovered ? "#6366f1" : "#cbd5e1", transition: "color 0.12s ease" }} />
    </div>
  );
}

// ─── validation panel ─────────────────────────────────────────────────────────

function ValidationPanel({ validation, cards }: { validation?: Validation | null; cards: Card_[] }) {
  // Show a placeholder when the run has never been validated. Without this we
  // returned null silently, which made it look like the panel was broken.
  if (!validation) {
    return (
      <Card size="small" style={{ marginBottom: 16, borderColor: "#e2e8f0", background: "#f8fafc" }} styles={{ body: { padding: "12px 16px" } }}>
        <Space size={6}>
          <BulbOutlined style={{ color: "#94a3b8" }} />
          <Text type="secondary" style={{ fontSize: 12 }}>
            This run hasn&apos;t been validated yet. Click <b>Validate</b> above to check the cards against a screenshot.
          </Text>
        </Space>
      </Card>
    );
  }
  const status = validation.status;

  if (status === "queued" || status === "running") {
    return (
      <Card size="small" style={{ marginBottom: 16, borderColor: "#bae6fd", background: "#f0f9ff" }} styles={{ body: { padding: "12px 16px" } }}>
        <Space>
          <Spin size="small" />
          <Text style={{ fontSize: 12, color: "#0369a1" }}>
            {status === "queued" ? "Validation queued…" : "Validating against screenshot…"}
          </Text>
        </Space>
      </Card>
    );
  }

  if (status === "failed") {
    return (
      <Card size="small" style={{ marginBottom: 16, borderColor: "#fecaca", background: "#fef2f2" }} styles={{ body: { padding: "12px 16px" } }}>
        <Space direction="vertical" size={4} style={{ width: "100%" }}>
          <Text style={{ fontSize: 12, color: "#b91c1c", fontWeight: 600 }}>
            <CloseCircleFilled /> Validation failed
          </Text>
          {validation.error && <Text type="secondary" style={{ fontSize: 11 }}>{validation.error}</Text>}
        </Space>
      </Card>
    );
  }

  // If status is anything we don't recognise (or missing), still surface the
  // raw payload rather than silently rendering nothing — otherwise users see a
  // blank page and assume the validation is missing.
  if (status !== "complete") {
    return (
      <Card size="small" style={{ marginBottom: 16, borderColor: "#fde68a", background: "#fffbeb" }} styles={{ body: { padding: "12px 16px" } }}>
        <Space direction="vertical" size={6} style={{ width: "100%" }}>
          <Text style={{ fontSize: 12, color: "#b45309", fontWeight: 600 }}>
            Validation payload present, status: <code>{String(status) || "(missing)"}</code>
          </Text>
          <Text type="secondary" style={{ fontSize: 11 }}>
            Click <b>Re-validate</b> above to refresh. If this keeps happening, check the DB row&apos;s <code>validation</code> column.
          </Text>
        </Space>
      </Card>
    );
  }

  // A "fail" caused by an unreadable/blocked screenshot means validation
  // COULDN'T RUN — not that the catalogue is wrong. Render it as a distinct
  // amber "couldn't validate" state so it isn't confused with a real defect.
  const verdict = validation.unreadable ? "unreadable" : (validation.verdict || "fail");
  const verdictCfg: Record<string, { color: string; bg: string; border: string; label: string; icon: React.ReactNode }> = {
    pass:          { color: "#15803d", bg: "#f0fdf4", border: "#bbf7d0", label: "Validation passed",       icon: <CheckCircleFilled /> },
    issues_found:  { color: "#b45309", bg: "#fffbeb", border: "#fde68a", label: "Issues found",            icon: <BulbOutlined /> },
    fail:          { color: "#b91c1c", bg: "#fef2f2", border: "#fecaca", label: "Validation failed",       icon: <CloseCircleFilled /> },
    unreadable:    { color: "#a16207", bg: "#fffbeb", border: "#fde68a", label: "Couldn't validate (page not captured)", icon: <CloseCircleFilled /> },
  };
  const cfg = verdictCfg[verdict] || verdictCfg.fail;

  const missingCount = validation.missing_widgets?.length || 0;
  const extraCount = validation.extra_cards?.length || 0;
  const fieldCount = validation.field_issues?.length || 0;
  const totalIssues = missingCount + extraCount + fieldCount;

  return (
    <Card
      size="small"
      style={{ marginBottom: 16, borderColor: cfg.border, background: cfg.bg }}
      styles={{ body: { padding: "14px 18px" } }}
    >
      <div style={{ display: "flex", alignItems: "flex-start", justifyContent: "space-between", gap: 12, marginBottom: missingCount + extraCount + fieldCount > 0 ? 12 : 0 }}>
        <div>
          <div style={{ fontSize: 12, fontWeight: 700, color: cfg.color, display: "inline-flex", alignItems: "center", gap: 6, marginBottom: 4 }}>
            {cfg.icon}<span>{cfg.label}</span>
            {totalIssues > 0 && (
              <Tag style={{ fontSize: 10, marginLeft: 4, borderColor: cfg.border, background: "#fff", color: cfg.color }}>
                {totalIssues} issue{totalIssues === 1 ? "" : "s"}
              </Tag>
            )}
          </div>
          {validation.summary && (
            <div style={{ fontSize: 12, color: "#475569", marginBottom: 4 }}>{validation.summary}</div>
          )}
          <div style={{ fontSize: 10, color: "#94a3b8" }}>
            {validation.model && <span>{validation.model}</span>}
            {validation.confidence !== undefined && <span> · confidence {Math.round(validation.confidence * 100)}%</span>}
            {validation.duration_ms && <span> · {(validation.duration_ms / 1000).toFixed(1)}s</span>}
            {validation.total_tokens && <span> · {validation.total_tokens.toLocaleString()} tokens</span>}
          </div>
        </div>
      </div>

      {missingCount > 0 && (
        <div style={{ marginTop: 10 }}>
          <div style={{ fontSize: 11, fontWeight: 600, color: "#b45309", marginBottom: 4 }}>Missing widgets ({missingCount})</div>
          <div style={{ display: "flex", flexDirection: "column", gap: 4 }}>
            {validation.missing_widgets?.map((m, i) => (
              <div key={`m-${i}`} style={{ fontSize: 11, color: "#475569", padding: "6px 10px", background: "#fff", border: "1px solid #fde68a", borderRadius: 6 }}>
                <Tag style={{ fontSize: 9, marginRight: 6 }}>{m.type}</Tag>
                {m.description}
                {m.approximate_location && <Text type="secondary" style={{ fontSize: 10, marginLeft: 6 }}>· {m.approximate_location}</Text>}
              </div>
            ))}
          </div>
        </div>
      )}

      {extraCount > 0 && (
        <div style={{ marginTop: 10 }}>
          <div style={{ fontSize: 11, fontWeight: 600, color: "#b45309", marginBottom: 4 }}>Extra cards not visible on page ({extraCount})</div>
          <div style={{ display: "flex", flexDirection: "column", gap: 4 }}>
            {validation.extra_cards?.map((m, i) => {
              const card = m.card_index !== undefined ? cards[m.card_index] : null;
              return (
                <div key={`e-${i}`} style={{ fontSize: 11, color: "#475569", padding: "6px 10px", background: "#fff", border: "1px solid #fde68a", borderRadius: 6 }}>
                  <Tag style={{ fontSize: 9, marginRight: 6 }}>#{m.card_index} {card?.card_type}</Tag>
                  {card && <Text style={{ fontSize: 11, marginRight: 6 }}>{card.brand_name} — {card.product_name}</Text>}
                  <Text style={{ fontSize: 11 }}>{m.issue}</Text>
                </div>
              );
            })}
          </div>
        </div>
      )}

      {fieldCount > 0 && (
        <div style={{ marginTop: 10 }}>
          <div style={{ fontSize: 11, fontWeight: 600, color: "#b45309", marginBottom: 4 }}>Field issues ({fieldCount})</div>
          <div style={{ display: "flex", flexDirection: "column", gap: 4 }}>
            {validation.field_issues?.map((m, i) => {
              const card = m.card_index !== undefined ? cards[m.card_index] : null;
              return (
                <div key={`f-${i}`} style={{ fontSize: 11, color: "#475569", padding: "6px 10px", background: "#fff", border: "1px solid #fde68a", borderRadius: 6 }}>
                  <div>
                    <Tag style={{ fontSize: 9, marginRight: 6 }}>#{m.card_index} {card?.card_type}</Tag>
                    <Text style={{ fontSize: 11, fontWeight: 600 }}>{m.field}</Text>
                  </div>
                  <div style={{ marginTop: 2, fontSize: 11 }}>
                    <Text type="danger" style={{ fontSize: 11 }}>got: {m.got}</Text>
                    <Text type="secondary" style={{ fontSize: 11, margin: "0 6px" }}>·</Text>
                    <Text type="success" style={{ fontSize: 11 }}>expected: {m.expected}</Text>
                  </div>
                  {m.evidence && <Text type="secondary" style={{ fontSize: 10 }}>{m.evidence}</Text>}
                </div>
              );
            })}
          </div>
        </div>
      )}
    </Card>
  );
}


// ─── detail view ──────────────────────────────────────────────────────────────

function DetailView({
  run,
  index,
  onBack,
  onValidate,
  onRecatalogue,
  history,
  historyLoading,
  onPickHistoryRun,
}: {
  run: Run;
  index: number;
  onBack: () => void;
  // `modelOverride`: undefined → backend uses its default vision model
  // (gpt-4o); a value from the dropdown menu overrides per-call.
  onValidate: (id: number, modelOverride?: string) => void;
  // `modelOverride` lets the caller pick a different model when clicking a
  // menu item; undefined means "use the original run's model" (default action).
  onRecatalogue: (run: Run, modelOverride?: string, forceLive?: boolean) => void;
  history: Run[];
  historyLoading: boolean;
  onPickHistoryRun: (run: Run) => void;
}) {
  const topRef = useRef<HTMLDivElement>(null);
  const byType = cardsByType(run.cards);
  const [forceLive, setForceLive] = useState(false);

  const status = (run.debug as { status?: string } | undefined)?.status;
  const isPending = status === "pending" || status === "running";

  // Older runs for the same URL (this one excluded), most-recent-first.
  // `history` is fetched in the parent and already ordered newest-first.
  const olderRuns = history.filter((r) => r.id !== run.id);

  useEffect(() => {
    topRef.current?.scrollIntoView({ behavior: "smooth", block: "start" });
  }, []);

  return (
    <div ref={topRef}>
      {/* back bar */}
      <div style={{ display: "flex", alignItems: "center", gap: 12, marginBottom: 20 }}>
        <button
          onClick={onBack}
          style={{
            display: "inline-flex", alignItems: "center", gap: 6, fontSize: 13,
            color: "#6366f1", background: "none", border: "1px solid #c7d2fe",
            borderRadius: 8, padding: "5px 12px", cursor: "pointer",
            fontFamily: "var(--font-geist-sans)", fontWeight: 500,
          }}
        >
          <ArrowLeftOutlined style={{ fontSize: 12 }} />All runs
        </button>
        <span style={{ fontSize: 12, color: "#cbd5e1" }}>Run #{index + 1}</span>
      </div>

      {/* run header card */}
      <Card
        size="small"
        style={{
          marginBottom: 16,
          borderColor: isPending ? "#c7d2fe" : "#e8ecf0",
          background: isPending ? "#f5f7ff" : undefined,
        }}
        styles={{ body: { padding: "14px 18px" } }}
      >
        <div style={{ display: "flex", alignItems: "flex-start", justifyContent: "space-between", gap: 12 }}>
          <div>
            <div style={{ display: "flex", alignItems: "center", gap: 8, marginBottom: 4 }}>
              <ExperimentOutlined style={{ color: "#6366f1", fontSize: 13 }} />
              <span style={{ fontSize: 11, fontWeight: 700, color: "#6366f1", letterSpacing: "0.05em", textTransform: "uppercase" }}>
                Beta Run #{index + 1}
              </span>
              {isPending && (
                <Tag style={{
                  fontSize: 10, padding: "0 7px", lineHeight: "16px",
                  background: "#eef2ff", borderColor: "#c7d2fe", color: "#4338ca",
                  fontWeight: 600, marginLeft: 4,
                }}>
                  <Spin size="small" style={{ marginRight: 4 }} />
                  {status === "running" ? "Cataloguing…" : "Queued…"}
                </Tag>
              )}
            </div>
            <div style={{ fontFamily: "var(--font-geist-mono)", fontSize: 14, fontWeight: 600, color: "#0f172a", wordBreak: "break-all", marginBottom: 8 }}>
              {urlLabel(run.url)}
            </div>
            <div style={{ display: "flex", alignItems: "center", gap: 14, flexWrap: "wrap" }}>
              <span style={{ fontSize: 11, color: "#94a3b8", display: "inline-flex", alignItems: "center", gap: 3 }}>
                <ClockCircleOutlined style={{ fontSize: 10 }} />{formatTs(run.run_at)}
              </span>
              {run.model_name && (
                <span style={{ fontSize: 11, color: "#94a3b8", display: "inline-flex", alignItems: "center", gap: 3 }}>
                  <ExperimentOutlined style={{ fontSize: 10 }} />{run.model_name}
                </span>
              )}
              {isPending ? (
                <span style={{ fontSize: 11, color: "#4338ca", display: "inline-flex", alignItems: "center", gap: 4, fontStyle: "italic" }}>
                  <Spin size="small" />Waiting for results…
                </span>
              ) : (
                <span style={{ fontSize: 11, color: "#94a3b8", display: "inline-flex", alignItems: "center", gap: 3 }}>
                  <DatabaseOutlined style={{ fontSize: 10 }} />{run.contexts_sent} contexts → {run.cards_returned} cards
                </span>
              )}
            </div>
            <div style={{ marginTop: 10 }}>
              <TypePills cards={run.cards} />
            </div>
          </div>
          <Space size={8} style={{ flexShrink: 0 }}>
            <a
              href={run.url} target="_blank" rel="noreferrer"
              style={{
                fontSize: 11, color: "#64748b", display: "inline-flex", alignItems: "center", gap: 4,
                textDecoration: "none", border: "1px solid #e2e8f0", borderRadius: 7,
                padding: "5px 10px", whiteSpace: "nowrap",
              }}
            >
              <LinkOutlined /> Open page
            </a>
            <a
              href={`${getApiBase()}/content-api/runs/${run.id}/s3-html`}
              target="_blank" rel="noreferrer"
              title="Live-pulls the archived HTML from S3 (no local copy stored)"
              style={{
                fontSize: 11, color: "#0891b2", display: "inline-flex", alignItems: "center", gap: 4,
                textDecoration: "none", border: "1px solid #a5f3fc", borderRadius: 7,
                padding: "5px 10px", whiteSpace: "nowrap", background: "#ecfeff",
              }}
            >
              <DatabaseOutlined /> View S3 HTML
            </a>
            {/* Split-button: primary click re-catalogues with the original
                run's model (the common case). The chevron opens a menu for
                picking a different model — useful when you want to A/B a
                page across models without going back to the review hub. */}
            <Dropdown.Button
              size="small"
              icon={<DownOutlined />}
              onClick={() => onRecatalogue(run, undefined, forceLive)}
              disabled={isPending}
              buttonsRender={([leftBtn, rightBtn]) => [
                React.cloneElement(leftBtn as React.ReactElement<{ icon?: React.ReactNode; style?: React.CSSProperties }>, {
                  icon: <ReloadOutlined />,
                  style: { fontSize: 11 },
                }),
                rightBtn,
              ]}
              menu={{
                items: [
                  {
                    key: "header",
                    label: (
                      <span style={{ fontSize: 11, color: "#94a3b8", fontWeight: 600, letterSpacing: "0.04em", textTransform: "uppercase" }}>
                        Re-catalogue with…
                      </span>
                    ),
                    disabled: true,
                  },
                  { type: "divider" as const },
                  ...MODEL_OPTIONS.map((m): NonNullable<MenuProps["items"]>[number] => ({
                    key: m.value,
                    label: (
                      <Space size={6}>
                        <span style={{ fontSize: 12 }}>{m.label}</span>
                        {m.value === run.model_name && (
                          <Tag style={{ fontSize: 9, margin: 0, padding: "0 5px", lineHeight: "15px" }}>
                            original
                          </Tag>
                        )}
                      </Space>
                    ),
                    onClick: () => onRecatalogue(run, m.value, forceLive),
                  })),
                ],
              }}
              title={isPending
                ? "Cataloguing is already in progress for this run."
                : `Click to re-catalogue with the original model (${run.model_name || "default"}). Use the chevron to pick a different model.`}
            >
              Re-catalogue
            </Dropdown.Button>
            <Tooltip title="Skip the S3 archive and fetch the live page via ScrapingBee. Use when the archived HTML is stale.">
              <Checkbox
                checked={forceLive}
                onChange={(e) => setForceLive(e.target.checked)}
                style={{ fontSize: 11, color: forceLive ? "#ea580c" : "#64748b", whiteSpace: "nowrap" }}
              >
                Live fetch
              </Checkbox>
            </Tooltip>
            {/* Same split-button pattern as Re-catalogue — main click uses
                the default vision model (gpt-4o); chevron lets you pick
                another. Note: only vision-capable models will produce
                useful output here; the menu intentionally lists all of
                them and trusts the user to know which support image input. */}
            {(() => {
              const validating = run.validation?.status === "queued" || run.validation?.status === "running";
              const previousModel = run.validation?.model;
              const isComplete = run.validation?.status === "complete";
              return (
                <Dropdown.Button
                  size="small"
                  icon={<DownOutlined />}
                  onClick={() => onValidate(run.id)}
                  disabled={isPending || validating}
                  loading={validating}
                  buttonsRender={([leftBtn, rightBtn]) => [
                    React.cloneElement(leftBtn as React.ReactElement<{ icon?: React.ReactNode; style?: React.CSSProperties }>, {
                      icon: <CheckCircleFilled />,
                      style: { fontSize: 11 },
                    }),
                    rightBtn,
                  ]}
                  menu={{
                    items: [
                      {
                        key: "header",
                        label: (
                          <span style={{ fontSize: 11, color: "#94a3b8", fontWeight: 600, letterSpacing: "0.04em", textTransform: "uppercase" }}>
                            Validate with…
                          </span>
                        ),
                        disabled: true,
                      },
                      { type: "divider" as const },
                      ...MODEL_OPTIONS.map((m): NonNullable<MenuProps["items"]>[number] => ({
                        key: m.value,
                        label: (
                          <Space size={6}>
                            <span style={{ fontSize: 12 }}>{m.label}</span>
                            {m.value === previousModel && (
                              <Tag style={{ fontSize: 9, margin: 0, padding: "0 5px", lineHeight: "15px" }}>
                                previous
                              </Tag>
                            )}
                          </Space>
                        ),
                        onClick: () => onValidate(run.id, m.value),
                      })),
                    ],
                  }}
                  title={
                    isPending ? "Wait for cataloguing to finish before validating."
                      : `Click to validate with the default vision model. Use the chevron to pick a different model.`
                  }
                >
                  {isComplete ? "Re-validate" : "Validate"}
                </Dropdown.Button>
              );
            })()}
          </Space>
        </div>
      </Card>

      {/* Page history strip — every previous run for the SAME URL. Lets the
          user flip between historical extractions without going back to the
          all-runs list. Hidden when this is the only run we know about. */}
      {(historyLoading || olderRuns.length > 0) && (
        <Card
          size="small"
          style={{ marginBottom: 16, borderColor: "#e8ecf0" }}
          styles={{ body: { padding: "10px 14px" } }}
        >
          <div style={{ display: "flex", alignItems: "center", gap: 10, flexWrap: "wrap" }}>
            <span style={{
              fontSize: 10, fontWeight: 700, color: "#64748b",
              letterSpacing: "0.05em", textTransform: "uppercase",
              display: "inline-flex", alignItems: "center", gap: 5,
            }}>
              <ClockCircleOutlined style={{ fontSize: 11 }} />
              Page history
            </span>
            {historyLoading && <Spin size="small" />}
            {!historyLoading && olderRuns.length === 0 && (
              <span style={{ fontSize: 11, color: "#94a3b8" }}>
                No prior extractions for this URL.
              </span>
            )}
            {olderRuns.slice(0, 12).map((r) => {
              const rStatus = (r.debug as { status?: string } | undefined)?.status;
              const isOk = rStatus === "complete" || (!rStatus && r.cards_returned > 0);
              return (
                <button
                  key={r.id}
                  type="button"
                  onClick={() => onPickHistoryRun(r)}
                  title={`${formatTs(r.run_at)} · ${r.model_name || "model?"} · ${r.cards_returned} cards`}
                  style={{
                    display: "inline-flex", alignItems: "center", gap: 5,
                    background: "#fff", border: "1px solid #e2e8f0",
                    borderRadius: 999, padding: "2px 9px", cursor: "pointer",
                    fontSize: 11, color: "#475569", fontFamily: "var(--font-geist-sans)",
                  }}
                  onMouseEnter={(e) => { e.currentTarget.style.borderColor = "#c7d2fe"; e.currentTarget.style.color = "#4338ca"; }}
                  onMouseLeave={(e) => { e.currentTarget.style.borderColor = "#e2e8f0"; e.currentTarget.style.color = "#475569"; }}
                >
                  <span style={{ fontWeight: 600 }}>#{r.id}</span>
                  <span style={{ color: "#94a3b8" }}>{formatTs(r.run_at)}</span>
                  <span style={{
                    fontSize: 10, fontWeight: 600,
                    color: isOk ? "#16a34a" : "#94a3b8",
                  }}>
                    {r.cards_returned}c
                  </span>
                </button>
              );
            })}
            {olderRuns.length > 12 && (
              <span style={{ fontSize: 11, color: "#94a3b8" }}>
                +{olderRuns.length - 12} more
              </span>
            )}
          </div>
        </Card>
      )}

      {/* Prominent in-progress banner while extraction is running. Replaces
          the empty card list / "0 cards" output so users don't think the run
          finished with no results. */}
      {isPending && (
        <Card
          size="small"
          style={{ marginBottom: 16, borderColor: "#c7d2fe", background: "#eef2ff" }}
          styles={{ body: { padding: "14px 18px" } }}
        >
          <Space>
            <Spin />
            <div>
              <div style={{ fontSize: 13, fontWeight: 600, color: "#4338ca" }}>
                {status === "running" ? "Cataloguing in progress…" : "Cataloguing queued…"}
              </div>
              <div style={{ fontSize: 11, color: "#6366f1", marginTop: 2 }}>
                Fetching the page, sending contexts to the LLM, and writing cards.
                This usually takes 20–60 seconds. The page will update automatically.
              </div>
            </div>
          </Space>
        </Card>
      )}

      <ValidationPanel validation={run.validation} cards={run.cards} />

      {/* one Card per widget type */}
      <Space direction="vertical" size={10} style={{ width: "100%" }}>
        {WIDGET_ORDER.filter((t) => byType[t]?.length).map((t) => {
          const cfg = WIDGET_CONFIG[t] ?? { label: t, color: "#64748b", bg: "#f8fafc", border: "#e2e8f0", icon: null };
          return (
            <Card
              key={t}
              size="small"
              type="inner"
              title={(() => {
                const lc = countLinks(byType[t]);
                return (
                  <span style={{ display: "inline-flex", alignItems: "center", gap: 6, fontSize: 12, color: cfg.color, flexWrap: "wrap" }}>
                    {cfg.icon}
                    <span style={{ fontWeight: 600, textTransform: "uppercase", letterSpacing: "0.03em" }}>{cfg.label}</span>
                    <span style={{ fontWeight: 400, color: "#94a3b8" }}>{byType[t].length}</span>
                    <ImageOnlyCount cards={byType[t]} />
                    <TextOnlyCount cards={byType[t]} />
                    <Tooltip title={`image: ${lc.image} · name: ${lc.name} · button: ${lc.button} · other: ${lc.other}`}>
                      <Tag style={{ fontSize: 9, margin: 0, padding: "0 5px", lineHeight: "16px",
                        borderColor: "#e2e8f0", background: "#f8fafc", color: "#475569",
                        display: "inline-flex", alignItems: "center", gap: 3, fontWeight: 500, cursor: "help" }}>
                        <LinkOutlined /> {lc.total} links
                      </Tag>
                    </Tooltip>
                  </span>
                );
              })()}
              styles={{
                header: { background: cfg.bg, borderBottomColor: cfg.border, minHeight: 36 },
                body: { padding: 0 },
              }}
              style={{ borderColor: cfg.border }}
            >
              <CardsTable cards={byType[t]} />
            </Card>
          );
        })}
      </Space>
    </div>
  );
}

// ─── pipeline modal ───────────────────────────────────────────────────────────

type FlowRule = { hint: string; condition: string };
type FlowStep = { step: number; title: string; detail: string; rules?: FlowRule[] };
type PipelineData = { system_prompt: string; flow: FlowStep[] };

const HINT_COLORS: Record<string, string> = {
  carousel_card:     "#7c3aed",
  table_widget:      "#2563eb",
  table_widget_mob:  "#0891b2",
  table_widget_desk: "#1d4ed8",
  cta_builder:       "#64748b",
  header_cta:        "#9333ea",
  sticky_header:     "#0f766e",
  fpo:               "#d97706",
  product_card:      "#16a34a",
};

function PipelineModal({ open, onClose }: { open: boolean; onClose: () => void }) {
  const [data, setData] = React.useState<PipelineData | null>(null);
  const [tab, setTab] = React.useState<"flow" | "prompt">("flow");

  useEffect(() => {
    if (!open || data) return;
    fetch(`${getApiBase()}/content-api/pipeline`)
      .then((r) => r.json())
      .then(setData)
      .catch(console.error);
  }, [open, data]);

  return (
    <Modal
      open={open}
      onCancel={onClose}
      footer={<Button onClick={onClose}>Close</Button>}
      title={
        <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
          <SettingOutlined style={{ color: "#6366f1" }} />
          <span style={{ fontWeight: 700, color: "#0f172a" }}>Extraction Pipeline</span>
        </div>
      }
      width={780}
      styles={{ body: { padding: "0 0 8px", maxHeight: "72vh", overflowY: "auto" } }}
    >
      {/* tab bar */}
      <div style={{ display: "flex", gap: 0, borderBottom: "1px solid #e8ecf0", padding: "0 24px" }}>
        {(["flow", "prompt"] as const).map((t) => (
          <button
            key={t}
            onClick={() => setTab(t)}
            style={{
              background: "none", border: "none", cursor: "pointer",
              padding: "10px 16px", fontSize: 13, fontWeight: 600,
              color: tab === t ? "#6366f1" : "#94a3b8",
              borderBottom: `2px solid ${tab === t ? "#6366f1" : "transparent"}`,
              marginBottom: -1,
              fontFamily: "var(--font-geist-sans)",
            }}
          >
            {t === "flow" ? <><ApartmentOutlined style={{ marginRight: 6 }} />End-to-End Flow</> : <><CodeOutlined style={{ marginRight: 6 }} />System Prompt</>}
          </button>
        ))}
      </div>

      {!data && (
        <div style={{ display: "flex", justifyContent: "center", padding: 40 }}>
          <Spin />
        </div>
      )}

      {data && tab === "flow" && (
        <div style={{ padding: "20px 24px" }}>
          <Steps
            direction="vertical"
            size="small"
            current={data.flow.length}
            items={data.flow.map((s) => ({
              title: <span style={{ fontWeight: 600, fontSize: 13, color: "#0f172a" }}>{s.title}</span>,
              description: (
                <div style={{ marginTop: 4, marginBottom: s.rules ? 10 : 0 }}>
                  <p style={{ margin: "0 0 8px", fontSize: 12, color: "#475569", lineHeight: 1.6 }}>{s.detail}</p>
                  {s.rules && (
                    <div style={{ display: "flex", flexDirection: "column", gap: 4 }}>
                      {s.rules.map((r) => (
                        <div key={r.hint} style={{ display: "flex", alignItems: "baseline", gap: 8 }}>
                          <span style={{
                            fontSize: 10, fontWeight: 700, fontFamily: "var(--font-geist-mono)",
                            color: HINT_COLORS[r.hint] ?? "#64748b",
                            background: "#f8fafc", border: `1px solid #e2e8f0`,
                            borderRadius: 4, padding: "1px 6px", whiteSpace: "nowrap", flexShrink: 0,
                          }}>
                            {r.hint}
                          </span>
                          <span style={{ fontSize: 12, color: "#64748b" }}>{r.condition}</span>
                        </div>
                      ))}
                    </div>
                  )}
                </div>
              ),
            }))}
          />
        </div>
      )}

      {data && tab === "prompt" && (
        <div style={{ padding: "16px 24px" }}>
          <pre style={{
            margin: 0, padding: "14px 16px",
            background: "#0f172a", color: "#e2e8f0",
            borderRadius: 10, fontSize: 12,
            fontFamily: "var(--font-geist-mono)",
            lineHeight: 1.7, whiteSpace: "pre-wrap", wordBreak: "break-word",
          }}>
            {data.system_prompt}
          </pre>
        </div>
      )}
    </Modal>
  );
}

// ─── evals modal ──────────────────────────────────────────────────────────────

type EvalsRun = {
  id: number;
  url: string;
  run_at: string | null;
  model: string;
  contexts_sent: number;
  cards_returned: number;
  completion: number;
  input_tokens: number;
  output_tokens: number;
  cached_input_tokens: number;
  total_tokens: number;
  duration_ms: number | null;
  cost_usd: number;
  response_status: string | null;
  incomplete_reason: string | null;
};

type EvalsByModel = {
  model: string;
  runs: number;
  input_tokens: number;
  output_tokens: number;
  cached_input_tokens: number;
  total_tokens: number;
  cost_usd: number;
  avg_completion: number;
  avg_duration_ms: number | null;
  cards_total: number;
  contexts_total: number;
};

type EvalsByUrl = {
  url: string;
  latest_run_id: number;
  latest_run_at: string | null;
  contexts: number;
  cards: number;
  completion: number;
  model: string;
  input_tokens: number;
  output_tokens: number;
  duration_ms: number | null;
  cost_usd: number;
};

type EvalsPricing = {
  as_of: string;
  currency: string;
  unit: string;
  table: Record<string, { input: number; cached_input: number; output: number }>;
};

type EvalsData = {
  summary: {
    total_runs: number;
    total_input_tokens: number;
    total_output_tokens: number;
    total_cached_input_tokens: number;
    total_tokens: number;
    total_cost_usd: number;
    avg_completion: number;
    avg_duration_ms: number | null;
    cache_hit_rate: number;
    cards_total: number;
    field_completeness: Record<string, number>;
    by_card_type: Record<string, number>;
  };
  by_model: EvalsByModel[];
  by_url: EvalsByUrl[];
  runs: EvalsRun[];
  pricing: EvalsPricing;
};

function fmtNum(n: number | null | undefined): string {
  if (n == null) return "—";
  if (n >= 1_000_000) return (n / 1_000_000).toFixed(2) + "M";
  if (n >= 1_000) return (n / 1_000).toFixed(1) + "k";
  return String(n);
}

function fmtMs(ms: number | null | undefined): string {
  if (ms == null) return "—";
  if (ms < 1000) return `${ms}ms`;
  return `${(ms / 1000).toFixed(1)}s`;
}

function fmtPct(v: number | null | undefined): string {
  if (v == null) return "—";
  return `${(v * 100).toFixed(1)}%`;
}

function fmtUsd(v: number | null | undefined): string {
  if (v == null) return "—";
  if (v < 0.01) return `$${v.toFixed(4)}`;
  return `$${v.toFixed(3)}`;
}

function StatTile({ label, value, sub }: { label: string; value: string; sub?: string }) {
  return (
    <div style={{
      flex: "1 1 140px", minWidth: 140,
      border: "1px solid #e2e8f0", borderRadius: 10, padding: "10px 12px",
      background: "#fafbff",
    }}>
      <div style={{ fontSize: 11, color: "#64748b", textTransform: "uppercase", letterSpacing: "0.04em", fontWeight: 600 }}>{label}</div>
      <div style={{ fontSize: 18, fontWeight: 700, color: "#0f172a", marginTop: 2, fontFamily: "var(--font-geist-mono)" }}>{value}</div>
      {sub && <div style={{ fontSize: 10, color: "#94a3b8", marginTop: 2 }}>{sub}</div>}
    </div>
  );
}

function EvalsModal({ open, onClose }: { open: boolean; onClose: () => void }) {
  const [data, setData] = useState<EvalsData | null>(null);
  const [loading, setLoading] = useState(false);

  useEffect(() => {
    if (!open) return;
    setLoading(true);
    fetch(`${getApiBase()}/content-api/evals`)
      .then((r) => r.json())
      .then((d) => { setData(d); setLoading(false); })
      .catch(() => setLoading(false));
  }, [open]);

  return (
    <Modal
      open={open}
      onCancel={onClose}
      footer={null}
      width={1100}
      title={
        <span style={{ display: "inline-flex", alignItems: "center", gap: 8 }}>
          <ApartmentOutlined style={{ color: "#6366f1" }} />
          <span style={{ fontWeight: 700, color: "#0f172a" }}>Evals</span>
          <span style={{ fontSize: 11, color: "#64748b", fontWeight: 400 }}>
            tokens, cost, completion & quality across all runs
          </span>
        </span>
      }
    >
      {loading && <div style={{ padding: 30, textAlign: "center" }}><Spin /></div>}
      {data && (
        <div style={{ display: "flex", flexDirection: "column", gap: 18, paddingTop: 4 }}>
          {/* Top tiles */}
          <div style={{ display: "flex", flexWrap: "wrap", gap: 8 }}>
            <StatTile label="Runs" value={String(data.summary.total_runs)} />
            <StatTile label="Cards extracted" value={String(data.summary.cards_total)} />
            <StatTile label="Completion" value={fmtPct(data.summary.avg_completion)} sub="total cards / total contexts" />
            <StatTile label="Total tokens" value={fmtNum(data.summary.total_tokens)} sub={`${fmtNum(data.summary.total_input_tokens)} in / ${fmtNum(data.summary.total_output_tokens)} out`} />
            <StatTile label="Cache hit" value={fmtPct(data.summary.cache_hit_rate)} sub={`${fmtNum(data.summary.total_cached_input_tokens)} cached`} />
            <StatTile
              label="Total cost"
              value={fmtUsd(data.summary.total_cost_usd)}
              sub={`estimated · pricing ${data.pricing?.as_of ?? "n/a"}`}
            />
            <StatTile label="Avg duration" value={fmtMs(data.summary.avg_duration_ms)} />
          </div>

          {/* Field completeness */}
          <div>
            <div style={{ fontSize: 12, fontWeight: 700, color: "#475569", textTransform: "uppercase", letterSpacing: "0.05em", marginBottom: 8 }}>
              Field completeness ({data.summary.cards_total} cards)
            </div>
            <div style={{ display: "flex", flexWrap: "wrap", gap: 6 }}>
              {Object.entries(data.summary.field_completeness).map(([k, v]) => {
                const isPct = !k.startsWith("avg_");
                const color = isPct
                  ? (v >= 0.85 ? "#16a34a" : v >= 0.5 ? "#d97706" : "#dc2626")
                  : "#0369a1";
                return (
                  <Tag key={k} style={{
                    fontSize: 11, padding: "2px 9px", border: `1px solid ${color}30`,
                    background: `${color}10`, color, fontWeight: 500,
                  }}>
                    {k.replace(/_/g, " ")}: {isPct ? fmtPct(v) : v.toFixed(2)}
                  </Tag>
                );
              })}
            </div>
          </div>

          {/* By model */}
          {data.by_model.length > 0 && (
            <div>
              <div style={{ fontSize: 12, fontWeight: 700, color: "#475569", textTransform: "uppercase", letterSpacing: "0.05em", marginBottom: 8 }}>
                By model
              </div>
              <Table
                size="small"
                dataSource={data.by_model}
                rowKey="model"
                pagination={false}
                columns={[
                  { title: "Model", dataIndex: "model", render: (v) => <code style={{ fontSize: 11 }}>{v}</code> },
                  { title: "Runs", dataIndex: "runs", align: "right" },
                  { title: "Cards", dataIndex: "cards_total", align: "right", render: (v, r) => `${v} / ${r.contexts_total}` },
                  { title: "Avg completion", dataIndex: "avg_completion", align: "right", render: (v) => fmtPct(v) },
                  { title: "Tokens", dataIndex: "total_tokens", align: "right", render: (_, r) => `${fmtNum(r.input_tokens)} in / ${fmtNum(r.output_tokens)} out` },
                  { title: "Cached", dataIndex: "cached_input_tokens", align: "right", render: (v) => fmtNum(v) },
                  { title: "Cost", dataIndex: "cost_usd", align: "right", render: (v) => fmtUsd(v) },
                  { title: "Avg dur", dataIndex: "avg_duration_ms", align: "right", render: (v) => fmtMs(v) },
                ]}
              />
            </div>
          )}

          {/* Pricing table — shown so users know costs are estimates, not authoritative */}
          {data.pricing && (
            <div>
              <div style={{ fontSize: 12, fontWeight: 700, color: "#475569", textTransform: "uppercase", letterSpacing: "0.05em", marginBottom: 8, display: "flex", alignItems: "center", gap: 8, flexWrap: "wrap" }}>
                <span>Pricing reference</span>
                <Tag style={{ fontSize: 10, margin: 0, padding: "0 7px", lineHeight: "16px",
                  background: "#fffbeb", borderColor: "#fde68a", color: "#b45309", fontWeight: 600 }}>
                  estimates · as of {data.pricing.as_of}
                </Tag>
                <span style={{ fontSize: 10, color: "#94a3b8", fontWeight: 400, textTransform: "none", letterSpacing: 0 }}>
                  {data.pricing.currency} {data.pricing.unit.replace(/_/g, " ")} · edit{" "}
                  <code style={{ fontFamily: "var(--font-geist-mono)", fontSize: 10, background: "#f1f5f9", border: "1px solid #e2e8f0", borderRadius: 3, padding: "0 3px" }}>
                    backend/app/ai/pricing.py
                  </code>{" "}to update
                </span>
              </div>
              <Table
                size="small"
                dataSource={Object.entries(data.pricing.table).map(([model, rates]) => ({ model, ...rates }))}
                rowKey="model"
                pagination={false}
                columns={[
                  { title: "Model", dataIndex: "model", render: (v) => <code style={{ fontSize: 11 }}>{v}</code> },
                  { title: "Input", dataIndex: "input", align: "right", render: (v: number) => `$${v.toFixed(2)}` },
                  { title: "Cached input", dataIndex: "cached_input", align: "right", render: (v: number) => `$${v.toFixed(3)}` },
                  { title: "Output", dataIndex: "output", align: "right", render: (v: number) => `$${v.toFixed(2)}` },
                ]}
              />
              <div style={{ fontSize: 10, color: "#94a3b8", marginTop: 6 }}>
                Models not listed above contribute $0 to the cost total — switch the model field on a run and update the table to keep estimates accurate.
              </div>
            </div>
          )}

          {/* All runs */}
          <div>
            <div style={{ fontSize: 12, fontWeight: 700, color: "#475569", textTransform: "uppercase", letterSpacing: "0.05em", marginBottom: 8 }}>
              All runs ({data.runs.length})
            </div>
            <Table
              size="small"
              dataSource={data.runs}
              rowKey="id"
              pagination={{ pageSize: 15 }}
              columns={[
                { title: "#", dataIndex: "id", width: 50 },
                {
                  title: "URL", dataIndex: "url",
                  render: (v: string) => <span style={{ fontSize: 11, fontFamily: "var(--font-geist-mono)" }}>{v.replace(/^https?:\/\/(www\.)?forbes\.com/, "")}</span>,
                },
                { title: "Model", dataIndex: "model", width: 90, render: (v) => <code style={{ fontSize: 10 }}>{v}</code> },
                {
                  title: "Cards", width: 100, align: "right",
                  render: (_, r) => {
                    const ok = r.completion >= 1.0;
                    return <span style={{ color: ok ? "#16a34a" : r.completion >= 0.5 ? "#d97706" : "#dc2626", fontWeight: 600, fontSize: 11 }}>
                      {r.cards_returned} / {r.contexts_sent}
                    </span>;
                  },
                },
                { title: "In", dataIndex: "input_tokens", width: 70, align: "right", render: (v) => fmtNum(v) },
                { title: "Out", dataIndex: "output_tokens", width: 70, align: "right", render: (v) => fmtNum(v) },
                { title: "Cached", dataIndex: "cached_input_tokens", width: 70, align: "right", render: (v) => fmtNum(v) },
                { title: "Dur", dataIndex: "duration_ms", width: 60, align: "right", render: (v) => fmtMs(v) },
                { title: "Cost", dataIndex: "cost_usd", width: 70, align: "right", render: (v) => fmtUsd(v) },
                {
                  title: "Status", width: 80,
                  render: (_, r) => r.incomplete_reason
                    ? <Tag color="warning" style={{ fontSize: 9, margin: 0 }}>{r.incomplete_reason}</Tag>
                    : r.response_status === "completed"
                      ? <Tag color="success" style={{ fontSize: 9, margin: 0 }}>ok</Tag>
                      : <Tag style={{ fontSize: 9, margin: 0 }}>{r.response_status || "—"}</Tag>,
                },
              ]}
            />
          </div>
        </div>
      )}
    </Modal>
  );
}

// ─── page ─────────────────────────────────────────────────────────────────────

// Next 15 + Turbopack requires useSearchParams() to be inside a <Suspense>
// boundary, even for client components. We split into an inner component that
// uses the hook and a default export that wraps it. See progress/page.tsx for
// the same pattern.
function ContentBetaPageInner() {
  const router = useRouter();
  const pathname = usePathname();
  const searchParams = useSearchParams();

  const [runs, setRuns] = useState<Run[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [selected, setSelected] = useState<{ run: Run; index: number } | null>(null);
  const [pipelineOpen, setPipelineOpen] = useState(false);
  const [evalsOpen, setEvalsOpen] = useState(false);

  // URL sync helpers — push ?run=ID when a run is opened, drop it on back.
  const openRun = React.useCallback((run: Run, index: number) => {
    setSelected({ run, index });
    const params = new URLSearchParams(Array.from(searchParams.entries()));
    params.set("run", String(run.id));
    router.replace(`${pathname}?${params.toString()}`);
  }, [router, pathname, searchParams]);

  const closeRun = React.useCallback(() => {
    setSelected(null);
    const params = new URLSearchParams(Array.from(searchParams.entries()));
    params.delete("run");
    const qs = params.toString();
    router.replace(qs ? `${pathname}?${qs}` : pathname);
  }, [router, pathname, searchParams]);

  // On mount / when runs load, honour ?run=ID by opening that run. If the run
  // isn't in the loaded list, fetch it directly so deep links to older runs work.
  useEffect(() => {
    const target = searchParams.get("run");
    if (!target) {
      if (selected) setSelected(null);
      return;
    }
    const id = Number(target);
    if (selected && selected.run.id === id) return;
    const idx = runs.findIndex((r) => r.id === id);
    if (idx >= 0) {
      setSelected({ run: runs[idx], index: idx });
      return;
    }
    if (runs.length === 0 && loading) return; // wait for list
    // Fetch the run directly if it's not in the list
    fetch(`${getApiBase()}/content-api/runs/${id}`)
      .then(async (r) => { if (!r.ok) throw new Error(`HTTP ${r.status}`); return r.json() as Promise<Run>; })
      .then((run) => setSelected({ run, index: 0 }))
      .catch(() => message.error(`Run #${id} not found`));
  }, [searchParams, runs, loading, selected]);

  // Page-history strip on DetailView: all prior runs for the current URL.
  // Keyed by normalised URL so a navigate between runs of the same page
  // reuses the fetched history without re-fetching.
  const [historyByUrl, setHistoryByUrl] = useState<Record<string, Run[]>>({});
  const [historyLoadingUrl, setHistoryLoadingUrl] = useState<string | null>(null);

  // Load page history for the currently-selected run's URL. Cached by URL.
  useEffect(() => {
    if (!selected) return;
    const url = selected.run.url;
    if (!url) return;
    if (historyByUrl[url] !== undefined) return; // cached
    setHistoryLoadingUrl(url);
    fetch(`${getApiBase()}/content-api/runs?url=${encodeURIComponent(url)}&limit=50`)
      .then(async (r) => { if (!r.ok) throw new Error(`HTTP ${r.status}`); return r.json() as Promise<Run[]>; })
      .then((rows) => setHistoryByUrl((prev) => ({ ...prev, [url]: rows })))
      .catch(() => setHistoryByUrl((prev) => ({ ...prev, [url]: [] })))
      .finally(() => setHistoryLoadingUrl((cur) => (cur === url ? null : cur)));
  }, [selected, historyByUrl]);

  // Merge fresh runs (from list, polling, re-catalogue) into the per-URL
  // history cache so the strip stays current without extra fetches.
  useEffect(() => {
    if (!selected) return;
    const url = selected.run.url;
    const merged = new Map<number, Run>();
    for (const r of historyByUrl[url] ?? []) merged.set(r.id, r);
    for (const r of runs) if (r.url === url) merged.set(r.id, r);
    // Always include the currently-selected run, even if a deep-link skipped the list.
    merged.set(selected.run.id, selected.run);
    const next = Array.from(merged.values()).sort((a, b) => (b.run_at || "").localeCompare(a.run_at || ""));
    const prev = historyByUrl[url] ?? [];
    // Cheap shallow check to avoid render loops
    if (next.length !== prev.length || next.some((r, i) => prev[i]?.id !== r.id)) {
      setHistoryByUrl((cur) => ({ ...cur, [url]: next }));
    }
  }, [selected, runs, historyByUrl]);

  // Open a run that came from the history strip — same as opening a list row
  // but the entry may not be in the top-20 `runs` list, so we set selected
  // directly and sync the ?run= query param.
  const handlePickHistoryRun = React.useCallback((target: Run) => {
    if (selected && selected.run.id === target.id) return;
    setSelected({ run: target, index: 0 });
    const params = new URLSearchParams(Array.from(searchParams.entries()));
    params.set("run", String(target.id));
    router.replace(`${pathname}?${params.toString()}`);
  }, [selected, searchParams, router, pathname]);

  // on-demand run state
  const [runUrl, setRunUrl] = useState("");
  const [running, setRunning] = useState(false);
  const [runError, setRunError] = useState<string | null>(null);
  const [notifPerm, setNotifPerm] = useState<NotificationPermission | "unsupported">("default");

  useEffect(() => {
    if (typeof window !== "undefined" && "Notification" in window) {
      setNotifPerm(Notification.permission);
    } else {
      setNotifPerm("unsupported");
    }
  }, []);

  // Track whether we've loaded the full runs list yet. When a user deep-links
  // to ?run=ID we skip the list fetch entirely — no point loading 20 runs
  // when they only want to view one. The list loads on demand if/when the
  // user clears the run query param (closes the detail view).
  const [listLoaded, setListLoaded] = useState(false);

  const loadRunsList = React.useCallback(() => {
    setLoading(true);
    fetch(`${getApiBase()}/content-api/runs?limit=20`)
      .then(async (r) => { if (!r.ok) throw new Error(`HTTP ${r.status}`); return r.json() as Promise<Run[]>; })
      // API returns newest-first; preserve that so new runs and DB order both appear at the top.
      .then((data) => {
        setRuns(data);
        setLoading(false);
        setListLoaded(true);
        // Resume polling for any in-flight runs (e.g. user reloaded mid-extraction).
        for (const r of data) {
          const s = (r.debug as { status?: string } | undefined)?.status;
          if (s === "pending" || s === "running") pollRun(r.id);
        }
      })
      .catch((e) => { setError(String(e)); setLoading(false); });
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  useEffect(() => {
    const targetId = searchParams.get("run");

    // Deep link to a specific run → fetch only that run. Don't waste a
    // request on the full list; the user is here for one report.
    if (targetId) {
      const id = Number(targetId);
      if (!Number.isNaN(id)) {
        setLoading(true);
        fetch(`${getApiBase()}/content-api/runs/${id}`)
          .then(async (r) => { if (!r.ok) throw new Error(`HTTP ${r.status}`); return r.json() as Promise<Run>; })
          .then((run) => {
            // Seed the runs array with just this one so the detail view's
            // index-based navigation has something to anchor on.
            setRuns([run]);
            setSelected({ run, index: 0 });
            setLoading(false);
          })
          .catch((e) => { setError(String(e)); setLoading(false); });
      }
      return;
    }

    // No deep link → load the full list.
    loadRunsList();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  // If the user clears the ?run=... param (closes the detail view) and we
  // haven't yet loaded the list, fetch it now.
  useEffect(() => {
    if (!searchParams.get("run") && !listLoaded && !loading) {
      loadRunsList();
    }
  }, [searchParams, listLoaded, loading, loadRunsList]);

  const requestNotifPermission = async () => {
    if (typeof window === "undefined" || !("Notification" in window)) return;
    if (Notification.permission === "default") {
      const result = await Notification.requestPermission();
      setNotifPerm(result);
    }
  };

  const fireNotification = (title: string, body: string) => {
    if (typeof window === "undefined" || !("Notification" in window)) return;
    if (Notification.permission !== "granted") return;
    try {
      const n = new Notification(title, { body, icon: "/favicon.ico", tag: "beta-extract" });
      n.onclick = () => { window.focus(); n.close(); };
    } catch {
      // some browsers (e.g. mobile) require ServiceWorker.showNotification — ignore.
    }
  };

  // Poll a single pending run until status flips to complete / failed / no_data.
  // Updates the runs list in place; fires a browser notification on completion.
  const pollRun = (runId: number) => {
    let stopped = false;
    const tick = async () => {
      if (stopped) return;
      try {
        const r = await fetch(`${getApiBase()}/content-api/runs/${runId}`);
        if (!r.ok) return;
        const updated = (await r.json()) as Run;
        const status = (updated.debug as { status?: string } | undefined)?.status;
        setRuns((prev) => prev.map((p) => (p.id === runId ? updated : p)));
        // Keep DetailView in sync when polling resolves — otherwise the
        // "Cataloguing…" banner stays up even after the run completes.
        setSelected((s) => (s && s.run.id === runId ? { ...s, run: updated } : s));
        if (status && status !== "pending" && status !== "running") {
          stopped = true;
          if (status === "complete") {
            message.success(`Extraction complete — ${updated.cards_returned} cards`);
            fireNotification(
              "Beta extraction complete",
              `${updated.cards_returned} cards from ${new URL(updated.url).hostname}`,
            );
          } else if (status === "failed") {
            const err = (updated.debug as { error?: string } | undefined)?.error || "unknown error";
            message.error(`Extraction failed: ${err}`);
            fireNotification("Beta extraction failed", err);
          } else if (status === "no_data") {
            message.warning("Extraction returned no products");
            fireNotification("Beta extraction — no data", "No data-ecom-product nodes found");
          } else if (status === "redirected") {
            const debug = (updated.debug as { redirect_status?: number; redirect_location?: string } | undefined);
            const msg = `${debug?.redirect_status || "3xx"} redirect — skipped${debug?.redirect_location ? ` → ${debug.redirect_location}` : ""}`;
            message.warning(msg);
            fireNotification("Beta extraction — redirected", msg);
          } else if (status === "unreachable") {
            const debug = (updated.debug as { http_status?: number } | undefined);
            const msg = `Page unreachable (HTTP ${debug?.http_status || "4xx"})`;
            message.error(msg);
            fireNotification("Beta extraction — unreachable", msg);
          }
          return;
        }
      } catch {
        // ignore transient fetch errors
      }
      setTimeout(tick, 4000);
    };
    setTimeout(tick, 4000);
  };

  const handleValidate = async (runId: number, modelOverride?: string) => {
    try {
      // POST body is optional on this endpoint; only send one when the
      // user picked a specific model. Avoids forcing a model on default
      // clicks (backend can pick whatever VALIDATION_MODEL is set to).
      const init: RequestInit = { method: "POST" };
      if (modelOverride) {
        init.headers = { "Content-Type": "application/json" };
        init.body = JSON.stringify({ model: modelOverride });
      }
      const r = await fetch(`${getApiBase()}/content-api/runs/${runId}/validate`, init);
      if (!r.ok) {
        const detail = await r.json().catch(() => ({}));
        throw new Error(detail.detail || `HTTP ${r.status}`);
      }
      const queued = (await r.json()) as Run;
      setRuns((prev) => prev.map((p) => (p.id === runId ? queued : p)));
      setSelected((s) => (s && s.run.id === runId ? { ...s, run: queued } : s));
      message.info(
        modelOverride
          ? `Validation queued (${modelOverride}) — capturing screenshot…`
          : "Validation queued — capturing screenshot…",
      );

      // poll until validation status is complete or failed
      let stopped = false;
      const tick = async () => {
        if (stopped) return;
        try {
          const res = await fetch(`${getApiBase()}/content-api/runs/${runId}`);
          if (!res.ok) throw new Error(`HTTP ${res.status}`);
          const updated = (await res.json()) as Run;
          const status = updated.validation?.status;
          setRuns((prev) => prev.map((p) => (p.id === runId ? updated : p)));
          setSelected((s) => (s && s.run.id === runId ? { ...s, run: updated } : s));
          if (status === "complete") {
            stopped = true;
            const verdict = updated.validation?.verdict;
            if (updated.validation?.unreadable) message.warning("Couldn't validate — page screenshot wasn't captured. Try re-validating.");
            else if (verdict === "pass") message.success("Validation passed — cards match the page");
            else if (verdict === "issues_found") message.warning("Validation found issues");
            else message.error("Validation failed");
            return;
          }
          if (status === "failed") {
            stopped = true;
            message.error(`Validation failed: ${updated.validation?.error || "unknown error"}`);
            return;
          }
        } catch {
          // ignore transient errors
        }
        setTimeout(tick, 4000);
      };
      setTimeout(tick, 4000);
    } catch (e) {
      const msg = e instanceof Error ? e.message : String(e);
      message.error(`Failed to queue validation: ${msg}`);
    }
  };

  const handleDelete = async (runId: number) => {
    try {
      const r = await fetch(`${getApiBase()}/content-api/runs/${runId}`, { method: "DELETE" });
      if (!r.ok) {
        const detail = await r.json().catch(() => ({}));
        throw new Error(detail.detail || `HTTP ${r.status}`);
      }
      setRuns((prev) => prev.filter((p) => p.id !== runId));
      // If the deleted run was the open one, bounce back to the list.
      setSelected((s) => (s && s.run.id === runId ? null : s));
      message.success("Run deleted");
    } catch (e) {
      const msg = e instanceof Error ? e.message : String(e);
      message.error(`Failed to delete: ${msg}`);
    }
  };

  // Trigger a fresh extraction for the URL of an existing run and open the
  // new run when it lands. Used by the "Re-catalogue" button on the detail
  // view — pages can change under us and you sometimes need to compare the
  // older extraction against a current one.
  //
  // `modelOverride` lets the caller pick a different model from the menu;
  // when undefined, we re-use the original run's model (matches expectations
  // for a plain "Re-catalogue" click).
  const handleRecatalogue = async (run: Run, modelOverride?: string, forceLive?: boolean) => {
    const model = modelOverride || run.model_name;
    try {
      const r = await fetch(`${getApiBase()}/content-api/runs/extract`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ url: run.url, model, force_live: forceLive ?? false }),
      });
      if (!r.ok) {
        const detail = await r.json().catch(() => ({}));
        throw new Error(detail.detail || `HTTP ${r.status}`);
      }
      const newRun = (await r.json()) as Run;
      setRuns((prev) => [newRun, ...prev]);
      // Seed the per-URL history cache so the strip shows the new run + the
      // current one without waiting for a re-fetch.
      setHistoryByUrl((prev) => {
        const existing = prev[newRun.url] ?? (run.url === newRun.url ? prev[run.url] ?? [] : []);
        const merged = new Map<number, Run>();
        for (const r of existing) merged.set(r.id, r);
        merged.set(run.id, run);
        merged.set(newRun.id, newRun);
        const next = Array.from(merged.values()).sort((a, b) => (b.run_at || "").localeCompare(a.run_at || ""));
        return { ...prev, [newRun.url]: next };
      });
      pollRun(newRun.id);
      // Navigate to the new run (replaces ?run= query param).
      const params = new URLSearchParams(searchParams);
      params.set("run", String(newRun.id));
      router.replace(`${pathname}?${params.toString()}`);
      setSelected({ run: newRun, index: 0 });
      message.info(
        forceLive
          ? `Re-cataloguing live (ScrapingBee) — new run #${newRun.id} queued`
          : modelOverride && modelOverride !== run.model_name
          ? `Re-cataloguing with ${model} — new run #${newRun.id} queued`
          : `Re-cataloguing — new run #${newRun.id} queued`,
      );
    } catch (e) {
      const msg = e instanceof Error ? e.message : String(e);
      message.error(`Failed to re-catalogue: ${msg}`);
    }
  };

  const handleRun = async () => {
    const url = runUrl.trim();
    if (!url) { setRunError("Enter a URL"); return; }
    if (!/^https?:\/\//i.test(url)) { setRunError("URL must start with http:// or https://"); return; }
    setRunError(null);
    setRunning(true);
    await requestNotifPermission();
    try {
      const r = await fetch(`${getApiBase()}/content-api/runs/extract`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ url }),
      });
      if (!r.ok) {
        const detail = await r.json().catch(() => ({}));
        throw new Error(detail.detail || `HTTP ${r.status}`);
      }
      const newRun = (await r.json()) as Run;
      setRuns((prev) => [newRun, ...prev]);
      setRunUrl("");
      message.info("Extraction queued — running in background");
      pollRun(newRun.id);
    } catch (e) {
      const msg = e instanceof Error ? e.message : String(e);
      setRunError(msg);
      message.error(`Failed to queue extraction: ${msg}`);
    } finally {
      setRunning(false);
    }
  };

  return (
    <div style={{ maxWidth: 1200, margin: "0 auto", padding: "32px 24px 64px", fontFamily: "var(--font-geist-sans)" }}>
      <NavBar active="runs" />
      {/* page header */}
      <div style={{ marginBottom: 24 }}>
        <div style={{ display: "flex", alignItems: "center", gap: 10, marginBottom: 6 }}>
          <ExperimentOutlined style={{ fontSize: 20, color: "#6366f1" }} />
          <h1 style={{ margin: 0, fontSize: 20, fontWeight: 700, color: "#0f172a", letterSpacing: "-0.02em" }}>
            Beta Extraction
          </h1>
          <span style={{ fontSize: 11, color: "#6366f1", background: "#eef2ff", border: "1px solid #c7d2fe", borderRadius: 999, padding: "1px 8px", fontWeight: 600 }}>
            experimental
          </span>
          <Button
            size="small"
            icon={<ApartmentOutlined />}
            onClick={() => setEvalsOpen(true)}
            style={{ marginLeft: "auto", border: "1px solid #e2e8f0", color: "#64748b", background: "#fff", borderRadius: 8 }}
          >
            Evals
          </Button>
          <Button
            size="small"
            icon={<SettingOutlined />}
            onClick={() => setPipelineOpen(true)}
            style={{ border: "1px solid #e2e8f0", color: "#64748b", background: "#fff", borderRadius: 8 }}
          >
            Pipeline
          </Button>
        </div>
        {!selected && (
          <p style={{ margin: 0, fontSize: 13, color: "#64748b", lineHeight: 1.6, maxWidth: 560 }}>
            Anchors on every{" "}
            <code style={{ fontFamily: "var(--font-geist-mono)", fontSize: 12, background: "#f1f5f9", border: "1px solid #e2e8f0", borderRadius: 4, padding: "0 4px" }}>
              data-ecom-product
            </code>{" "}
            node, classifies by DOM ancestry, then extracts all fields in a single LLM call.
          </p>
        )}
      </div>

      {!selected && (
        <div style={{
          background: "#fff", border: "1px solid #e2e8f0", borderRadius: 12,
          padding: 14, marginBottom: 18,
          display: "flex", alignItems: "center", gap: 10,
          boxShadow: "0 1px 2px rgba(15,23,42,0.04)",
        }}>
          <PlayCircleFilled style={{ fontSize: 18, color: "#6366f1" }} />
          <Input
            placeholder="https://www.forbes.com/…  — paste a URL to run on demand"
            value={runUrl}
            onChange={(e) => setRunUrl(e.target.value)}
            onPressEnter={() => { if (!running) handleRun(); }}
            disabled={running}
            allowClear
            style={{ flex: 1, fontFamily: "var(--font-geist-mono)", fontSize: 13 }}
          />
          <Button
            type="primary"
            loading={running}
            onClick={handleRun}
            disabled={running}
            icon={running ? undefined : <PlayCircleFilled />}
            style={{
              background: "#6366f1",
              borderColor: "#6366f1",
              borderRadius: 8,
              fontWeight: 600,
              color: "#ffffff",
            }}
          >
            {running ? "Extracting…" : "Run"}
          </Button>
          <a
            href="/catalogue/content/batch"
            style={{
              fontSize: 12,
              color: "#6366f1",
              border: "1px solid #c7d2fe",
              borderRadius: 8,
              padding: "6px 12px",
              textDecoration: "none",
              fontWeight: 500,
              whiteSpace: "nowrap",
            }}
          >
            Batch validate →
          </a>
          <a
            href="/catalogue/content/history"
            style={{
              fontSize: 12,
              color: "#6366f1",
              border: "1px solid #c7d2fe",
              borderRadius: 8,
              padding: "6px 12px",
              textDecoration: "none",
              fontWeight: 500,
              whiteSpace: "nowrap",
            }}
          >
            Validation history →
          </a>
          {notifPerm === "default" && (
            <Tooltip title="Click to enable browser notifications when extraction finishes">
              <Button
                size="small"
                icon={<BellOutlined />}
                onClick={requestNotifPermission}
                style={{ border: "1px solid #fde68a", background: "#fffbeb", color: "#b45309", borderRadius: 8 }}
              >
                Enable alerts
              </Button>
            </Tooltip>
          )}
          {notifPerm === "granted" && (
            <Tooltip title="Browser notifications enabled">
              <span style={{ display: "inline-flex", alignItems: "center", gap: 4, fontSize: 11, color: "#16a34a", fontWeight: 600 }}>
                <BellOutlined /> Alerts on
              </span>
            </Tooltip>
          )}
        </div>
      )}

      {runError && !selected && (
        <div style={{ background: "#fef2f2", border: "1px solid #fecaca", borderRadius: 10, padding: "10px 14px", fontSize: 12, color: "#dc2626", marginBottom: 14 }}>
          {runError}
        </div>
      )}

      {running && !selected && (
        <div style={{
          background: "#eef2ff", border: "1px solid #c7d2fe", borderRadius: 10,
          padding: "12px 16px", fontSize: 12, color: "#4338ca", marginBottom: 18,
          display: "flex", alignItems: "center", gap: 10,
        }}>
          <Spin size="small" />
          <span>Fetching page, classifying nodes, calling the model… This usually takes 20–60s.</span>
        </div>
      )}

      {loading && <div style={{ display: "flex", justifyContent: "center", padding: 60 }}><Spin size="large" /></div>}

      {error && (
        <div style={{ background: "#fef2f2", border: "1px solid #fecaca", borderRadius: 10, padding: "14px 18px", fontSize: 13, color: "#dc2626" }}>
          Failed to load runs: {error}
        </div>
      )}

      {!loading && !error && !selected && (
        runs.length === 0
          ? <div style={{ background: "#f8fafc", border: "1px solid #e2e8f0", borderRadius: 10, padding: 32, textAlign: "center", fontSize: 13, color: "#94a3b8" }}>
              No beta runs found. Run the extraction pipeline first.
            </div>
          : runs.map((run, i) => (
              <RunListItem
                key={run.id}
                run={run}
                index={i}
                onClick={() => openRun(run, i)}
                onDelete={() => handleDelete(run.id)}
              />
            ))
      )}

      {!loading && !error && selected && (
        <DetailView
          run={selected.run}
          index={selected.index}
          onBack={closeRun}
          onValidate={handleValidate}
          onRecatalogue={handleRecatalogue}
          history={historyByUrl[selected.run.url] ?? []}
          historyLoading={historyLoadingUrl === selected.run.url}
          onPickHistoryRun={handlePickHistoryRun}
        />
      )}

      <PipelineModal open={pipelineOpen} onClose={() => setPipelineOpen(false)} />
      <EvalsModal open={evalsOpen} onClose={() => setEvalsOpen(false)} />
    </div>
  );
}

export default function ContentBetaPage() {
  return (
    <React.Suspense fallback={null}>
      <ContentBetaPageInner />
    </React.Suspense>
  );
}
