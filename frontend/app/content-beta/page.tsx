"use client";

import React, { useEffect, useRef, useState } from "react";
import "@ant-design/v5-patch-for-react-19";
import { Table, Card, Space, Spin, Tag, Tooltip, Typography, Modal, Button, Steps, Input, message } from "antd";
import type { ColumnsType } from "antd/es/table";
import {
  ExperimentOutlined,
  LinkOutlined,
  CheckCircleFilled,
  CloseCircleFilled,
  ThunderboltOutlined,
  TableOutlined,
  AppstoreOutlined,
  BulbOutlined,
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
} from "@ant-design/icons";

const { Text } = Typography;

const API_BASE =
  process.env.NEXT_PUBLIC_API_URL || "http://localhost:8000/sem-api";

// ─── types ───────────────────────────────────────────────────────────────────

type LinkObj = {
  url: string;
  link_type: "internal" | "external" | "none";
  nofollow: boolean;
  follow: boolean;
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
  other_links: LinkObj[];
  has_promotion: boolean;
  promotion_text: string;
  is_image_only?: boolean;
  is_text_only?: boolean;
};

type Run = {
  id: number;
  url: string;
  run_at: string;
  model_name: string;
  contexts_sent: number;
  cards_returned: number;
  cards: Card_[];
  debug: Record<string, unknown>;
};

// ─── widget config ────────────────────────────────────────────────────────────

const WIDGET_CONFIG: Record<
  string,
  { label: string; color: string; bg: string; border: string; icon: React.ReactNode }
> = {
  product_card:      { label: "Product Card",      color: "#16a34a", bg: "#f0fdf4", border: "#bbf7d0", icon: <AppstoreOutlined /> },
  table_widget:      { label: "Table Widget",       color: "#2563eb", bg: "#eff6ff", border: "#bfdbfe", icon: <TableOutlined /> },
  table_widget_mob:  { label: "Table (Mobile)",     color: "#0891b2", bg: "#ecfeff", border: "#a5f3fc", icon: <MobileOutlined /> },
  table_widget_desk: { label: "Table (Desktop)",    color: "#1d4ed8", bg: "#eff6ff", border: "#93c5fd", icon: <DesktopOutlined /> },
  carousel_card:     { label: "Carousel Card",      color: "#7c3aed", bg: "#f5f3ff", border: "#ddd6fe", icon: <ThunderboltOutlined /> },
  fpo:               { label: "FPO",                color: "#d97706", bg: "#fffbeb", border: "#fde68a", icon: <BulbOutlined /> },
  credit_card_fpo:   { label: "Credit Card FPO",    color: "#ea580c", bg: "#fff7ed", border: "#fed7aa", icon: <CreditCardOutlined /> },
  sticky_header:     { label: "Sticky Header",       color: "#0f766e", bg: "#f0fdfa", border: "#99f6e4", icon: <VerticalAlignTopOutlined /> },
  cta_builder:       { label: "CTA Builder",        color: "#64748b", bg: "#f8fafc", border: "#e2e8f0", icon: <BuildOutlined /> },
};

const WIDGET_ORDER = [
  "sticky_header", "product_card", "table_widget", "table_widget_mob", "table_widget_desk",
  "carousel_card", "fpo", "credit_card_fpo", "cta_builder",
];

// ─── helpers ──────────────────────────────────────────────────────────────────

function formatTs(iso: string) {
  try {
    return new Date(iso).toLocaleString("en-GB", {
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
  for (const c of cards) (map[c.card_type] ??= []).push(c);
  return map;
}

function countLinks(cards: Card_[]) {
  let image = 0, name = 0, button = 0, other = 0;
  for (const c of cards) {
    if (c.image_link?.url) image++;
    if (c.name_link?.url) name++;
    button += (c.button_links || []).filter((l) => l?.url).length;
    other += (c.other_links || []).filter((l) => l?.url).length;
  }
  return { image, name, button, other, total: image + name + button + other };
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
        <TooltipHeader label="Other" tip={
          <>
            <div style={{ fontWeight: 600, marginBottom: 4 }}>Catch-all links (array)</div>
            Any anchor with a real href that did NOT land in the Image, Name, or Buttons slots. ALL matches are kept (array, in DOM order).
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
            <span style={{ color: "#16a34a" }}>✓</span> when ANY of <code>button_links[*].link_type</code> or <code>image_link.link_type</code> is <code>external</code> — i.e. the row points to an off-Forbes destination (where affiliate commissions are earned).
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
      rowKey={(_, i) => String(i)}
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

function RunListItem({ run, index, onClick }: { run: Run; index: number; onClick: () => void }) {
  const [hovered, setHovered] = useState(false);
  return (
    <button
      onClick={onClick}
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
      <RightOutlined style={{ flexShrink: 0, fontSize: 12, color: hovered ? "#6366f1" : "#cbd5e1", transition: "color 0.12s ease" }} />
    </button>
  );
}

// ─── detail view ──────────────────────────────────────────────────────────────

function DetailView({ run, index, onBack }: { run: Run; index: number; onBack: () => void }) {
  const topRef = useRef<HTMLDivElement>(null);
  const byType = cardsByType(run.cards);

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
        style={{ marginBottom: 16, borderColor: "#e8ecf0" }}
        styles={{ body: { padding: "14px 18px" } }}
      >
        <div style={{ display: "flex", alignItems: "flex-start", justifyContent: "space-between", gap: 12 }}>
          <div>
            <div style={{ display: "flex", alignItems: "center", gap: 8, marginBottom: 4 }}>
              <ExperimentOutlined style={{ color: "#6366f1", fontSize: 13 }} />
              <span style={{ fontSize: 11, fontWeight: 700, color: "#6366f1", letterSpacing: "0.05em", textTransform: "uppercase" }}>
                Beta Run #{index + 1}
              </span>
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
              <span style={{ fontSize: 11, color: "#94a3b8", display: "inline-flex", alignItems: "center", gap: 3 }}>
                <DatabaseOutlined style={{ fontSize: 10 }} />{run.contexts_sent} contexts → {run.cards_returned} cards
              </span>
            </div>
            <div style={{ marginTop: 10 }}>
              <TypePills cards={run.cards} />
            </div>
          </div>
          <a
            href={run.url} target="_blank" rel="noreferrer"
            style={{
              fontSize: 11, color: "#64748b", display: "inline-flex", alignItems: "center", gap: 4,
              textDecoration: "none", border: "1px solid #e2e8f0", borderRadius: 7,
              padding: "5px 10px", whiteSpace: "nowrap", flexShrink: 0,
            }}
          >
            <LinkOutlined /> Open page
          </a>
        </div>
      </Card>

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
  sticky_header:     "#0f766e",
  fpo:               "#d97706",
  product_card:      "#16a34a",
};

function PipelineModal({ open, onClose }: { open: boolean; onClose: () => void }) {
  const [data, setData] = React.useState<PipelineData | null>(null);
  const [tab, setTab] = React.useState<"flow" | "prompt">("flow");

  useEffect(() => {
    if (!open || data) return;
    fetch(`${API_BASE}/content-beta-api/pipeline`)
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

// ─── page ─────────────────────────────────────────────────────────────────────

export default function ContentBetaPage() {
  const [runs, setRuns] = useState<Run[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [selected, setSelected] = useState<{ run: Run; index: number } | null>(null);
  const [pipelineOpen, setPipelineOpen] = useState(false);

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

  useEffect(() => {
    fetch(`${API_BASE}/content-beta-api/runs?limit=20`)
      .then(async (r) => { if (!r.ok) throw new Error(`HTTP ${r.status}`); return r.json() as Promise<Run[]>; })
      // API returns newest-first; preserve that so new runs and DB order both appear at the top.
      .then((data) => { setRuns(data); setLoading(false); })
      .catch((e) => { setError(String(e)); setLoading(false); });
  }, []);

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

  const handleRun = async () => {
    const url = runUrl.trim();
    if (!url) { setRunError("Enter a URL"); return; }
    if (!/^https?:\/\//i.test(url)) { setRunError("URL must start with http:// or https://"); return; }
    setRunError(null);
    setRunning(true);
    await requestNotifPermission();
    try {
      const r = await fetch(`${API_BASE}/content-beta-api/runs/extract`, {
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
      message.success(`Extraction complete — ${newRun.cards_returned} cards`);
      fireNotification(
        "Beta extraction complete",
        `${newRun.cards_returned} cards from ${new URL(newRun.url).hostname}`,
      );
    } catch (e) {
      const msg = e instanceof Error ? e.message : String(e);
      setRunError(msg);
      message.error(`Extraction failed: ${msg}`);
      fireNotification("Beta extraction failed", msg);
    } finally {
      setRunning(false);
    }
  };

  return (
    <div style={{ maxWidth: 1200, margin: "0 auto", padding: "32px 24px 64px", fontFamily: "var(--font-geist-sans)" }}>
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
            icon={<SettingOutlined />}
            onClick={() => setPipelineOpen(true)}
            style={{ marginLeft: "auto", border: "1px solid #e2e8f0", color: "#64748b", background: "#fff", borderRadius: 8 }}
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
              <RunListItem key={run.id} run={run} index={i} onClick={() => setSelected({ run, index: i })} />
            ))
      )}

      {!loading && !error && selected && (
        <DetailView run={selected.run} index={selected.index} onBack={() => setSelected(null)} />
      )}

      <PipelineModal open={pipelineOpen} onClose={() => setPipelineOpen(false)} />
    </div>
  );
}
