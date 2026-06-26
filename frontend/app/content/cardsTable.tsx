"use client";

// Shared, presentational renderer for a run's extracted cards.
//
// Lifted verbatim from the rich table in `runs/page.tsx` (the ?run=ID detail
// view) so the clean workspace run page shows IDENTICAL data — same columns,
// same link breakdown (image / name / buttons / phone / other), same monetised
// + promo cells, same tooltips. Kept here so both surfaces share one source of
// truth instead of drifting.

import React from "react";
import { Table, Tag, Tooltip, Typography, Card, Space, Button } from "antd";
import type { ColumnsType } from "antd/es/table";
import {
  LinkOutlined, CheckCircleFilled, CloseCircleFilled,
  PictureOutlined, FontSizeOutlined,
  TableOutlined,
  ProfileOutlined, StarOutlined, RetweetOutlined,
  CreditCardOutlined, VerticalAlignTopOutlined, BuildOutlined, FlagOutlined,
} from "@ant-design/icons";

const { Text } = Typography;

// ─── types ───────────────────────────────────────────────────────────────────

export type LinkObj = {
  url: string;
  link_type: "internal" | "external" | "none";
  nofollow: boolean;
  follow: boolean;
};

export type PhoneLinkObj = {
  phone_number: string;
  display_text: string;
  url: string;
  link_type: "external" | "none";
  nofollow: boolean;
  text: string;
};

export type Card_ = {
  item_id: string;
  card_type: string;
  widget_signal?: string;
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

// ─── shared cell components ───────────────────────────────────────────────────

export function AffiliateLink({ url, label }: { url?: string; label: string }) {
  if (!url) return <Text type="secondary" style={{ fontSize: 11 }}>—</Text>;
  return (
    <Tooltip title={<span style={{ wordBreak: "break-all", display: "block", maxWidth: 480 }}>{url}</span>}>
      <a href={url} target="_blank" rel="noreferrer" style={{ fontSize: 11, color: "#1677ff", whiteSpace: "nowrap" }}>
        <LinkOutlined style={{ marginRight: 4 }} />{label}
      </a>
    </Tooltip>
  );
}

export function NofollowBadge({ nofollow, type }: { nofollow: boolean; type: string }) {
  if (type === "internal" && nofollow)
    return <Tag style={{ fontSize: 10, marginLeft: 3, background: "#fff1f0", borderColor: "#ff4d4f", color: "#a8071a" }}>⚠ internal+nofollow</Tag>;
  if (type === "external" && !nofollow)
    return <Tag style={{ fontSize: 10, marginLeft: 3, background: "#fff1f0", borderColor: "#ffa39e", color: "#cf1322" }}>⚠ no nofollow</Tag>;
  return null;
}

export function ImageOnlyChip() {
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

export function TextOnlyChip() {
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

export function MostPopularChip() {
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

const TooltipHeader = ({ label, tip }: { label: string; tip: React.ReactNode }) => (
  <Tooltip title={<div style={{ fontSize: 11, lineHeight: 1.5 }}>{tip}</div>}>
    <span style={{ borderBottom: "1px dotted #94a3b8", cursor: "help" }}>{label}</span>
  </Tooltip>
);

// ─── cards table ──────────────────────────────────────────────────────────────

export function CardsTable({ cards }: { cards: Card_[] }) {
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
      render: (_: unknown, r: Card_) => (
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
      render: (_: unknown, r: Card_) =>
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
      render: (_: unknown, r: Card_) => {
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
      render: (_: unknown, r: Card_) => {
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
              <li>Text matches a CTA-verb (case-insensitive). Needed because table cells render CTAs as plain text without the placement tag.</li>
            </ul>
            <div style={{ marginTop: 4, opacity: 0.85 }}>
              ALL matches are kept (this column is an array). Order is DOM order; primary CTA is #1, secondary is #2, etc.
            </div>
          </>
        } />
      ),
      width: 200,
      render: (_: unknown, r: Card_) => {
        const links = r.button_links || [];
        if (links.length === 0) return <Text type="secondary" style={{ fontSize: 11 }}>—</Text>;
        return (
          <div style={{ display: "flex", flexDirection: "column", gap: 4 }}>
            {links.map((l: LinkObj, i: number) => (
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
              A phone CTA with a <code>data-url</code> affiliate tracking URL counts as <b>monetised</b>.
            </div>
          </>
        } />
      ),
      width: 130,
      render: (_: unknown, r: Card_) => {
        const links = (r.phone_links || []);
        if (links.length === 0) return <Text type="secondary" style={{ fontSize: 11 }}>—</Text>;
        return (
          <div style={{ display: "flex", flexDirection: "column", gap: 4 }}>
            {links.map((l: PhoneLinkObj, i: number) => (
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
              Excluded only: pure <code>#fragment</code> jump links.
            </div>
          </>
        } />
      ),
      width: 100,
      render: (_: unknown, r: Card_) => {
        const links = r.other_links || [];
        if (links.length === 0) return <Text type="secondary" style={{ fontSize: 11 }}>—</Text>;
        return (
          <div style={{ display: "flex", flexDirection: "column", gap: 4 }}>
            {links.map((l: LinkObj, i: number) => (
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
            <span style={{ color: "#16a34a" }}>✓</span> when ANY of <code>button_links[*].link_type</code>, <code>image_link.link_type</code>, <code>name_link.link_type</code>, or <code>phone_links[*].link_type</code> is <code>external</code>. <code>other_links</code> is intentionally excluded so editorial in-body links don&apos;t flip a card to monetised.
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
      render: (_: unknown, r: Card_) =>
        r.has_promotion && r.promotion_text
          ? <Tooltip title={r.promotion_text}><Tag style={{ fontSize: 10, background: "#fff7ed", borderColor: "#fed7aa", color: "#b45309" }}>🏷 Promo</Tag></Tooltip>
          : <Text type="secondary" style={{ fontSize: 11 }}>—</Text>,
    },
  ];

  return (
    <Table<Card_>
      dataSource={cards}
      columns={cols}
      rowKey={(card: Card_) => `${card.card_type}|${card.position}|${card.item_id}|${card.brand_name}|${card.product_name}`}
      size="small"
      pagination={false}
    />
  );
}

// ─── widget grouping (one section per component type) ─────────────────────────

const WIDGET_CONFIG: Record<
  string,
  { label: string; color: string; bg: string; border: string; icon: React.ReactNode }
> = {
  product_card:      { label: "Product Card",      color: "#16a34a", bg: "#f0fdf4", border: "#bbf7d0", icon: <ProfileOutlined /> },
  table_widget:      { label: "Tables",            color: "#2563eb", bg: "#eff6ff", border: "#bfdbfe", icon: <TableOutlined /> },
  carousel_card:     { label: "Carousel Card",     color: "#7c3aed", bg: "#f5f3ff", border: "#ddd6fe", icon: <RetweetOutlined /> },
  fpo:               { label: "FPO",               color: "#d97706", bg: "#fffbeb", border: "#fde68a", icon: <StarOutlined /> },
  credit_card_fpo:   { label: "Credit Card FPO",   color: "#ea580c", bg: "#fff7ed", border: "#fed7aa", icon: <CreditCardOutlined /> },
  sticky_header:     { label: "Sticky Header",     color: "#0f766e", bg: "#f0fdfa", border: "#99f6e4", icon: <VerticalAlignTopOutlined /> },
  cta_builder:       { label: "CTA Builder",       color: "#64748b", bg: "#f8fafc", border: "#e2e8f0", icon: <BuildOutlined /> },
  header_cta:        { label: "Header CTA",        color: "#9333ea", bg: "#faf5ff", border: "#e9d5ff", icon: <BuildOutlined /> },
};

const WIDGET_ORDER = [
  "sticky_header", "header_cta", "product_card", "table_widget",
  "carousel_card", "fpo", "credit_card_fpo", "cta_builder",
];

// All table_widget variants render visually as the same product set (the LLM
// classifies separately for mobile / desktop / responsive layouts, but it's the
// same input data). Treat them all as table_widget for display, deduped by
// item_id.
const TABLE_WIDGET_VARIANTS = new Set(["table_widget", "table_widget_mob", "table_widget_desk"]);

export function cardsByType(cards: Card_[]): Record<string, Card_[]> {
  const map: Record<string, Card_[]> = {};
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

// The component "fingerprint": the specific DOM token(s) that decided this group's
// card_type (e.g. "table:mkpl-market-table"). card_type is coarse — two different
// table layouts are both "table_widget" — so the signal is what tells variants
// apart. One group can carry more than one signal; show each distinct one.
function WidgetSignals({ cards }: { cards: Card_[] }) {
  const signals = Array.from(
    new Set(cards.map((c) => (c.widget_signal || "").trim()).filter(Boolean)),
  );
  if (signals.length === 0) return null;
  return (
    <>
      {signals.map((sig) => (
        <Tooltip key={sig} title={`Component fingerprint — the markup that classified this widget. Use it on the Components page to find every page this exact layout appears on.`}>
          <Tag style={{
            fontSize: 9, margin: 0, padding: "0 5px", lineHeight: "16px",
            borderColor: "#ddd6fe", background: "#f5f3ff", color: "#7c3aed",
            display: "inline-flex", alignItems: "center", gap: 3, fontWeight: 500, cursor: "help",
          }}>
            <code style={{ fontSize: 9 }}>{sig}</code>
          </Tag>
        </Tooltip>
      ))}
    </>
  );
}

// Renders the extracted cards SPLIT into one section per component/widget type
// (product cards, tables, carousels, FPOs …) — each with its own coloured
// header, counts and link summary. Same grouping as the legacy ?run=ID view.
export function GroupedCards({
  cards,
  onFlag,
  variant = "card",
}: {
  cards: Card_[];
  // When provided, each component group shows a small "Flag" button that hands
  // the card_type + human label back so the caller can drop it into the issue
  // bucket. Optional so the LLM surfaces stay unchanged.
  onFlag?: (cardType: string, label: string) => void;
  // "card" (default) — the original coloured inner-Card-per-group look used by
  // the admin/QA surfaces. "flush" — a low-chrome sectioned look (a thin header
  // strip + the table) used by the consumer page report so it reads as a clean
  // table rather than a stack of cards. Opt-in so other callers are unchanged.
  variant?: "card" | "flush";
}) {
  const byType = cardsByType(cards);
  // Known types first (in WIDGET_ORDER), then any unrecognised type so nothing
  // is silently dropped.
  const knownPresent = WIDGET_ORDER.filter((t) => byType[t]?.length);
  const extraPresent = Object.keys(byType).filter((t) => !WIDGET_ORDER.includes(t) && byType[t]?.length);
  const types = [...knownPresent, ...extraPresent];

  return (
    <Space direction="vertical" size={variant === "flush" ? 14 : 10} style={{ width: "100%" }}>
      {types.map((t) => {
        const cfg = WIDGET_CONFIG[t] ?? { label: t, color: "#64748b", bg: "#f8fafc", border: "#e2e8f0", icon: null };
        const lc = countLinks(byType[t]);

        const meta = (
          <>
            <WidgetSignals cards={byType[t]} />
            <ImageOnlyCount cards={byType[t]} />
            <TextOnlyCount cards={byType[t]} />
            <Tooltip title={`image: ${lc.image} · name: ${lc.name} · button: ${lc.button} · other: ${lc.other}`}>
              <Tag style={{ fontSize: 9, margin: 0, padding: "0 5px", lineHeight: "16px",
                borderColor: "#e2e8f0", background: "#f8fafc", color: "#475569",
                display: "inline-flex", alignItems: "center", gap: 3, fontWeight: 500, cursor: "help" }}>
                <LinkOutlined /> {lc.total} links
              </Tag>
            </Tooltip>
            {onFlag && (
              <Button
                size="small"
                type="text"
                icon={<FlagOutlined />}
                onClick={() => onFlag(t, cfg.label)}
                style={{ marginInlineStart: "auto", fontSize: 11, color: "#dc2626", height: 22, padding: "0 8px" }}
              >
                Flag issue
              </Button>
            )}
          </>
        );

        if (variant === "flush") {
          return (
            <div key={t} className="cx-group">
              <div className="cx-group__head">
                <span className="cx-dot" style={{ background: cfg.color }} />
                <span className="cx-group__label" style={{ color: cfg.color }}>{cfg.label}</span>
                <span style={{ fontWeight: 600, color: "#94a3b8", fontSize: 12 }}>{byType[t].length}</span>
                {meta}
              </div>
              <CardsTable cards={byType[t]} />
            </div>
          );
        }

        return (
          <Card
            key={t}
            size="small"
            type="inner"
            title={
              <span style={{ display: "inline-flex", alignItems: "center", gap: 6, fontSize: 12, color: cfg.color, flexWrap: "wrap" }}>
                {cfg.icon}
                <span style={{ fontWeight: 600, textTransform: "uppercase", letterSpacing: "0.03em" }}>{cfg.label}</span>
                <span style={{ fontWeight: 400, color: "#94a3b8" }}>{byType[t].length}</span>
                {meta}
              </span>
            }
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
  );
}
