"use client";

import React, { useEffect, useState } from "react";
import { Badge, Button, Modal, Tag, Tooltip } from "antd";
import { NotificationOutlined } from "@ant-design/icons";

// ─── data ────────────────────────────────────────────────────────────────────
//
// Append new entries at the TOP. The id of the most-recent entry is what we
// store in localStorage to decide whether to show the unread dot.

export type WhatsNewEntry = {
  id: string;
  date: string;
  title: string;
  tag?: "New" | "Improved" | "Fix";
  bullets: string[];
};

const WHATS_NEW: WhatsNewEntry[] = [
  {
    id: "2026-05-04-button-other-tooltips",
    date: "04 May 2026",
    tag: "Improved",
    title: "Stricter button rules + tooltips on every column (Beta extraction)",
    bullets: [
      "CTA-verb dictionary expanded: Get Started / Try Now / Sign Up / Free Trial / Buy / Subscribe / Compare Plans and many more now route to Buttons instead of Other.",
      "Internal-link products (CTAs that jump to a same-page review section like #found) are no longer filtered out — Found and Teladoc-style rows appear in their tables.",
      "Every column header now has a hover tooltip explaining what fills it and why.",
      "Run list now sorted newest-first to match DB order.",
    ],
  },
  {
    id: "2026-05-04-row-collapse",
    date: "04 May 2026",
    tag: "New",
    title: "Table rows now collapse cell-by-cell into a single product (Beta extraction)",
    bullets: [
      "Forbes comparison tables emit one data-ecom-product per cell (image / name / button / button). We now merge those cells into one row card with image_link, name_link, button_links[], other_links[].",
      "button_link → button_links: array (primary CTA first, secondary follow). other_links is a new catch-all to surface unknown link patterns.",
      "Total-links indicator on run header and per-widget header (hover for the breakdown).",
    ],
  },
  {
    id: "2026-05-03-on-demand",
    date: "03 May 2026",
    tag: "New",
    title: "On-demand extraction with browser notifications (Beta extraction)",
    bullets: [
      "Paste a URL on the Beta Extraction page and click Run — the pipeline fetches, extracts, saves, and pushes a Chrome notification when it's done.",
      "is_image_only / is_text_only flags mark wrapper nodes inside their parent widget.",
      "Captured run header shows context-count, card-count, and now total-link breakdown.",
    ],
  },
];

const STORAGE_KEY = "sem_whats_new_seen_id";

// ─── modal ───────────────────────────────────────────────────────────────────

function WhatsNewModal({ open, onClose }: { open: boolean; onClose: () => void }) {
  return (
    <Modal
      open={open}
      onCancel={onClose}
      footer={null}
      width={700}
      title={
        <span style={{ display: "inline-flex", alignItems: "center", gap: 8 }}>
          <NotificationOutlined style={{ color: "#6366f1" }} />
          <span style={{ fontWeight: 700, color: "#0f172a" }}>What&apos;s New</span>
          <span style={{ fontSize: 11, color: "#64748b", fontWeight: 400 }}>
            recent updates to the catalogue
          </span>
        </span>
      }
    >
      <div style={{ display: "flex", flexDirection: "column", gap: 14, paddingTop: 4 }}>
        {WHATS_NEW.map((e, i) => (
          <div
            key={e.id}
            style={{
              border: "1px solid #e2e8f0",
              borderRadius: 10,
              padding: "12px 14px",
              background: i === 0 ? "#fafbff" : "#fff",
              borderLeft: i === 0 ? "3px solid #6366f1" : "1px solid #e2e8f0",
            }}
          >
            <div style={{ display: "flex", alignItems: "center", gap: 8, marginBottom: 6, flexWrap: "wrap" }}>
              <span style={{ fontSize: 11, color: "#94a3b8", fontFamily: "var(--font-geist-mono)" }}>
                {e.date}
              </span>
              {e.tag && (
                <Tag
                  style={{
                    fontSize: 10, margin: 0, padding: "0 8px", lineHeight: "16px",
                    background: e.tag === "New" ? "#ecfdf5" : e.tag === "Fix" ? "#fff7ed" : "#eef2ff",
                    borderColor: e.tag === "New" ? "#a7f3d0" : e.tag === "Fix" ? "#fed7aa" : "#c7d2fe",
                    color: e.tag === "New" ? "#047857" : e.tag === "Fix" ? "#b45309" : "#4338ca",
                    fontWeight: 600,
                  }}
                >
                  {e.tag}
                </Tag>
              )}
              <span style={{ fontSize: 13, fontWeight: 600, color: "#0f172a" }}>{e.title}</span>
            </div>
            <ul style={{ margin: 0, paddingLeft: 18, fontSize: 12, lineHeight: 1.7, color: "#475569" }}>
              {e.bullets.map((b, j) => (
                <li key={j}>{b}</li>
              ))}
            </ul>
          </div>
        ))}
      </div>
    </Modal>
  );
}

// ─── trigger button (header) ─────────────────────────────────────────────────

export default function WhatsNewButton() {
  const [open, setOpen] = useState(false);
  const [unread, setUnread] = useState(false);

  useEffect(() => {
    if (typeof window === "undefined") return;
    const seen = window.localStorage.getItem(STORAGE_KEY);
    setUnread(WHATS_NEW.length > 0 && seen !== WHATS_NEW[0].id);
  }, []);

  const handleOpen = () => {
    setOpen(true);
    if (typeof window !== "undefined" && WHATS_NEW.length > 0) {
      window.localStorage.setItem(STORAGE_KEY, WHATS_NEW[0].id);
    }
    setUnread(false);
  };

  return (
    <>
      <Tooltip title="What's new in the catalogue">
        <Badge dot={unread} offset={[-3, 3]} className="header-nav-whats-new">
          <Button
            className="header-nav-icon-btn header-nav-icon-btn--ghost"
            type="default"
            icon={<NotificationOutlined />}
            onClick={handleOpen}
            aria-label="What's new"
          />
        </Badge>
      </Tooltip>
      <WhatsNewModal open={open} onClose={() => setOpen(false)} />
    </>
  );
}
