"use client";

import React from "react";
import {
  Card,
  ConfigProvider,
  Typography,
  Space,
  Tag,
  Collapse,
} from "antd";
import Link from "next/link";

/**
 * Authoring / reference UI for content-catalogue widget prompts.
 * Prompt source files live in the repo under backend/app/ai/content_lab/prompts/
 * and are not loaded dynamically yet — this page is the human-facing index.
 */
export default function ContentLabPage() {
  return (
    <ConfigProvider
      theme={{
        token: {
          colorBgLayout: "#ffffff",
          colorPrimary: "#FF512F",
          borderRadiusLG: 12,
        },
      }}
    >
      <div
        style={{
          padding: "60px 24px 24px",
          maxWidth: 960,
          margin: "0 auto",
        }}
      >
        <Space direction="vertical" size="large" style={{ width: "100%" }}>
          <div>
            <Link href="/admin" style={{ fontSize: 13 }}>
              ← Admin
            </Link>
            <Typography.Title level={3} style={{ marginTop: 12, marginBottom: 8 }}>
              Content Lab
            </Typography.Title>
            <Typography.Paragraph type="secondary" style={{ marginBottom: 0 }}>
              Refined, widget-specific instructions for the{" "}
              <strong>content catalogue</strong> pipeline (
              <code>card_type</code> taxonomy). Use this to align the LLM contract
              with real Forbes UI: placement, look-and-feel, and what must never be
              mistaken for a product (e.g. feedback strips, nav CTAs). Pair each
              section with screenshots you capture in the wild.
            </Typography.Paragraph>
          </div>

          <Card size="small" title="Repository paths">
            <Typography.Paragraph style={{ marginBottom: 8 }}>
              Prompt fragments are versioned next to the Python extractors (not
              in the Next app):
            </Typography.Paragraph>
            <ul style={{ marginTop: 0, paddingLeft: 20, lineHeight: 1.6 }}>
              <li>
                <code>backend/app/ai/content_lab/prompts/product_card/BASE.md</code>{" "}
                — product_card core rules
              </li>
              <li>
                <code>backend/app/ai/content_lab/prompts/product_card/verticals/*.md</code>{" "}
                — Health, Money, etc.
              </li>
              <li>
                <code>backend/app/ai/content_lab/prompts/product_card/page_types/*.md</code>{" "}
                — optional listicle vs hub vs category page nuances
              </li>
            </ul>
            <Typography.Paragraph type="secondary" style={{ marginBottom: 0 }}>
              Wiring these files into <code>build_content_prompt()</code> in{" "}
              <code>extract_content.py</code> is a follow-up: today they are the
              source of truth for copy-paste and PR review.
            </Typography.Paragraph>
          </Card>

          <Card size="small" title="Widget coverage">
            <Space wrap>
              <Tag color="green">product_card — started</Tag>
              <Tag>table_widget — next</Tag>
              <Tag>carousel_card</Tag>
              <Tag>fpo / credit_card_fpo</Tag>
              <Tag>cta_builder</Tag>
              <Tag>generic_widget</Tag>
            </Space>
            <Typography.Paragraph type="secondary" style={{ marginTop: 12, marginBottom: 0 }}>
              Add screenshots per widget (desktop + mobile if layouts diverge) and
              note DOM placement: main rail vs in-article module vs rail duplicate.
            </Typography.Paragraph>
          </Card>

          <Card size="small" title="Screenshot checklist (for your collection)">
            <Collapse
              size="small"
              items={[
                {
                  key: "1",
                  label: "What to capture",
                  children: (
                    <ul style={{ margin: 0, paddingLeft: 20, lineHeight: 1.6 }}>
                      <li>Full product card with logo, title, superlative, rating, price line, CTA</li>
                      <li>Same card on hover if CTA or disclosure changes</li>
                      <li>Neighbouring content (so we can exclude “helpful?” / feedback)</li>
                      <li>URL bar or page title for page-type context</li>
                    </ul>
                  ),
                },
                {
                  key: "2",
                  label: "How the pipeline uses pixels today",
                  children: (
                    <Typography.Paragraph style={{ marginBottom: 0 }}>
                      See the answer in the project docs: content extraction sends a{" "}
                      <strong>full-page PNG</strong> from ScrapingBee as a multimodal
                      <code> input_image</code> (high detail) together with HTML and
                      hints. It is <strong>not</strong> cropped to a single card.
                      Decisions about widget boundaries still rely on HTML + rules;
                      the screenshot disambiguates layout and visible CTAs the DOM may
                      hide or lazy-load. SEM production daily tasks use a different
                      pipeline (<code>process.py</code> + <code>extract.py</code>) but
                      also attach the same style of screenshot for the brand/product
                      LLM.
                    </Typography.Paragraph>
                  ),
                },
              ]}
            />
          </Card>
        </Space>
      </div>
    </ConfigProvider>
  );
}
