"use client";

// Consumer per-page report.
//
// The catalogued-content table (/content) links each URL here. This is a
// READ-ONLY, consumer-facing view: page metadata + the catalogued components for
// the page's latest run, rendered with the shared GroupedCards renderer. It
// deliberately carries NO admin tooling (no run viewer, no flagging, no
// re-catalogue) — those live in the admin workspace.

import "@ant-design/v5-patch-for-react-19";
import React from "react";
import { use } from "react";
import Link from "next/link";
import { useSearchParams } from "next/navigation";
import {
  Card, Typography, Tag, Space, Spin, Button, ConfigProvider, Empty, Result,
} from "antd";
import { ArrowLeftOutlined, ExportOutlined, DownloadOutlined } from "@ant-design/icons";
import axios from "axios";
import { GroupedCards, type Card_ } from "../../cardsTable";
import { getApiBase } from "@/src/lib/api";
import EditorialMentionsCard from "@/src/components/EditorialMentionsCard";

const { Title } = Typography;


type PageReport = {
  page_id: string;
  url: string;
  vertical: string | null;
  primary_category: string | null;
  team: string | null;
  channel: string | null;
  airtable_id: string | null;
  run: {
    id: number;
    run_at: string | null;
    model_name: string | null;
    contexts_sent: number;
    cards_returned: number;
    cards: Card_[];
    debug: Record<string, unknown>;
    validation: unknown;
  } | null;
};

function urlLabel(url: string) {
  try {
    const u = new URL(url);
    const host = u.hostname.replace(/^www\./, "");
    // On forbes.com the leading section segment (advisor, health, ...) is
    // redundant noise — drop it and show only the rest of the path.
    if (host === "forbes.com") {
      const rest = u.pathname.replace(/^\/[^/]+/, "");
      return rest || host;
    }
    return host + u.pathname;
  } catch {
    return url;
  }
}

export default function ContentPageReport({
  params,
}: {
  params: Promise<{ page_id: string }>;
}) {
  // useSearchParams (inside the inner component) requires a Suspense boundary
  // or the production build de-opts to client-side rendering / errors out.
  return (
    <React.Suspense fallback={null}>
      <ContentPageReportInner params={params} />
    </React.Suspense>
  );
}

function ContentPageReportInner({
  params,
}: {
  params: Promise<{ page_id: string }>;
}) {
  const { page_id } = use(params);
  // page_id is not unique (redirect-pinned ids collide across URLs); the table
  // passes the exact URL so the backend can resolve the right content_pages row.
  const searchParams = useSearchParams();
  const urlParam = searchParams.get("url");
  // Filters the user had applied on /content, round-tripped so the back-link
  // restores them instead of dumping the user on an unfiltered list.
  const returnParam = searchParams.get("return");
  const backHref = returnParam ? `/content?${returnParam}` : "/content";
  const [data, setData] = React.useState<PageReport | null>(null);
  const [loading, setLoading] = React.useState(true);
  const [notFound, setNotFound] = React.useState(false);
  const [error, setError] = React.useState(false);
  const [reloadKey, setReloadKey] = React.useState(0);

  React.useEffect(() => {
    let cancelled = false;
    (async () => {
      setLoading(true);
      setNotFound(false);
      setError(false);
      try {
        const qs = urlParam ? `?url=${encodeURIComponent(urlParam)}` : "";
        const res = await axios.get<PageReport>(`${getApiBase()}/content-api/pages/${encodeURIComponent(page_id)}${qs}`);
        if (!cancelled) setData(res.data);
      } catch (err) {
        if (cancelled) return;
        // Only a genuine 404 means "no catalogue record"; anything else
        // (network blip, 5xx) is a transient error the user can retry.
        if (axios.isAxiosError(err) && err.response?.status === 404) {
          setNotFound(true);
        } else {
          setError(true);
        }
      } finally {
        if (!cancelled) setLoading(false);
      }
    })();
    return () => {
      cancelled = true;
    };
  }, [page_id, urlParam, reloadKey]);

  const cards = data?.run?.cards || [];

  // Client-side CSV of this page's catalogued components (one row per card).
  // Mirrors the columns of the list-level /pages/export.csv so a single-page
  // export slots into the same spreadsheet workflow.
  const downloadCsv = React.useCallback(() => {
    if (!data) return;
    const rows = data.run?.cards || [];
    const link = (o: unknown) => ((o || {}) as { url?: string }).url || "";
    const linkType = (o: unknown) => ((o || {}) as { link_type?: string }).link_type || "";
    const header = [
      "Page URL", "Vertical", "Primary Category", "Page Type", "Team", "Channel", "Run Date",
      "Card Type", "Position", "Listing Section", "Carousel Rail", "Brand Name", "Product Name",
      "Product ID", "Star Rating", "Superlative", "Is Monetised", "Network", "Has CTA", "CTA Text",
      "Image Link URL", "Image Link Type", "Name Link URL", "Name Link Type",
      "Primary Button URL", "Primary Button Type", "All Button URLs",
      "Has Promotion", "Promotion Text",
    ];
    const pagePrefix = [
      data.url, data.vertical || "", data.primary_category || "", "", data.team || "", data.channel || "",
      data.run?.run_at || "",
    ];
    const cell = (v: unknown): string => {
      if (v === null || v === undefined) return "";
      const s = typeof v === "boolean" ? (v ? "TRUE" : "FALSE") : String(v);
      return /[",\n]/.test(s) ? `"${s.replace(/"/g, '""')}"` : s;
    };
    const lines = [header.map(cell).join(",")];
    if (rows.length === 0) {
      lines.push(pagePrefix.map(cell).join(",") + ",".repeat(header.length - pagePrefix.length));
    }
    for (const c of rows as unknown as Record<string, unknown>[]) {
      const buttons = (c.button_links as unknown[]) || [];
      const primaryBtn = buttons[0];
      const allBtnUrls = buttons.map((b) => link(b)).filter(Boolean).join(" | ");
      lines.push([
        ...pagePrefix,
        c.card_type, c.position, c.listing_section, c.carousel_rail_index, c.brand_name, c.product_name,
        c.item_id, c.star_rating, c.superlative, c.is_monetised, c.network, c.has_cta, c.cta_text,
        link(c.image_link), linkType(c.image_link), link(c.name_link), linkType(c.name_link),
        link(primaryBtn), linkType(primaryBtn), allBtnUrls,
        c.has_promotion, c.promotion_text,
      ].map(cell).join(","));
    }
    const csv = "﻿" + lines.join("\r\n");
    const blob = new Blob([csv], { type: "text/csv;charset=utf-8" });
    const href = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = href;
    const slug = urlLabel(data.url).replace(/[^a-z0-9]+/gi, "-").replace(/^-+|-+$/g, "").slice(0, 60) || "page";
    a.download = `content_report_${slug}.csv`;
    document.body.appendChild(a);
    a.click();
    document.body.removeChild(a);
    URL.revokeObjectURL(href);
  }, [data]);

  return (
    <ConfigProvider theme={{ token: { colorPrimary: "#1d4ed8", borderRadius: 10 } }}>
      <div className="cx-scope cx-row-zebra" style={{ maxWidth: 1400, margin: "0 auto", padding: "28px 24px 48px" }}>
        <div style={{ marginBottom: 16 }}>
          <Link href={backHref} style={{ fontSize: 13, color: "#64748b" }}>
            <ArrowLeftOutlined /> Back to catalogued content
          </Link>
        </div>

        {loading ? (
          <div style={{ display: "flex", justifyContent: "center", padding: "80px 0" }}>
            <Spin size="large" />
          </div>
        ) : error ? (
          <Result
            status="error"
            title="Couldn't load this page"
            subTitle="Something went wrong fetching the catalogue record. Please try again."
            extra={<Button type="primary" onClick={() => setReloadKey((k) => k + 1)}>Retry</Button>}
          />
        ) : notFound || !data ? (
          <Result status="404" title="Page not found" subTitle="This page has no catalogue record yet." />
        ) : (
          <>
            <div className="cx-hero" style={{ padding: "22px 24px", marginBottom: 18 }}>
              <span className="cx-eyebrow">Page report</span>
              <div style={{ display: "flex", justifyContent: "space-between", gap: 16, flexWrap: "wrap", alignItems: "flex-start", marginTop: 12 }}>
                <Title level={3} style={{ margin: 0, fontWeight: 800, letterSpacing: "-0.01em", wordBreak: "break-word" }}>
                  {urlLabel(data.url)}
                </Title>
                <Space size={8}>
                  <Button size="small" icon={<DownloadOutlined />} onClick={downloadCsv} disabled={!data.run}>Export CSV</Button>
                  <a href={data.url} target="_blank" rel="noreferrer">
                    <Button className="cx-btn-gradient" size="small" icon={<ExportOutlined />}>Open page</Button>
                  </a>
                </Space>
              </div>
              <div style={{ marginTop: 10 }}>
                <Space size={6} wrap>
                  {data.vertical && <Tag>{data.vertical}</Tag>}
                  {data.primary_category && <Tag>{data.primary_category}</Tag>}
                  {data.team && <Tag>{data.team}</Tag>}
                  {data.channel && <Tag style={{ color: "#1e40af", background: "#eff6ff", borderColor: "#bfdbfe" }}>{data.channel}</Tag>}
                </Space>
              </div>
              {data.run && (
                <div style={{ display: "flex", gap: 10, marginTop: 16, flexWrap: "wrap" }}>
                  <div className="cx-stat">
                    <span className="cx-stat__value">{data.run.cards_returned}</span>
                    <span className="cx-stat__label">Components</span>
                  </div>
                  <div className="cx-stat">
                    <span className="cx-stat__value">{cards.filter((c) => c.is_monetised).length}</span>
                    <span className="cx-stat__label">Monetised</span>
                  </div>
                  {data.run.run_at && (
                    <div className="cx-stat">
                      <span className="cx-stat__value" style={{ fontSize: 15 }}>
                        {new Date(data.run.run_at).toLocaleDateString("en-GB", { day: "2-digit", month: "short", year: "numeric" })}
                      </span>
                      <span className="cx-stat__label">Last catalogued</span>
                    </div>
                  )}
                </div>
              )}
            </div>

            {data.run && cards.length > 0 ? (
              <GroupedCards cards={cards} variant="flush" />
            ) : (
              <Card size="small" className="cx-card">
                <Empty description="No components catalogued for this page yet." />
              </Card>
            )}

            <EditorialMentionsCard url={data.url} />
          </>
        )}
      </div>
    </ConfigProvider>
  );
}
