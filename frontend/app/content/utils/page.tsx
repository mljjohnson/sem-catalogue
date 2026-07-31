"use client";

import "@ant-design/v5-patch-for-react-19";
import Link from "next/link";
import { Button, Card, ConfigProvider, Tag, Typography } from "antd";
import { ArrowRightOutlined, ToolOutlined, SafetyOutlined } from "@ant-design/icons";

const { Paragraph, Text } = Typography;

/**
 * Hub for content catalogue QA utilities (nofollow compliance, etc.).
 * Styled to match /content (cx blue catalogue theme).
 */
export default function ContentUtilsPage() {
  return (
    <ConfigProvider theme={{ token: { colorPrimary: "#1d4ed8", borderRadius: 10 } }}>
      <div className="cx-scope" style={{ maxWidth: 720, margin: "0 auto", padding: "28px 24px 48px" }}>
        <Card className="cx-card" styles={{ body: { padding: "28px 24px" } }}>
          <div style={{ display: "flex", alignItems: "flex-start", gap: 16, marginBottom: 8 }}>
            <span
              style={{
                width: 48,
                height: 48,
                borderRadius: 12,
                display: "inline-flex",
                alignItems: "center",
                justifyContent: "center",
                color: "#fff",
                background: "linear-gradient(135deg, #1d4ed8, #3b82f6)",
                flexShrink: 0,
              }}
            >
              <ToolOutlined style={{ fontSize: 22 }} />
            </span>
            <div>
              <h1 style={{ margin: 0, fontSize: 24, fontWeight: 800, letterSpacing: "-0.02em", color: "#0f172a" }}>
                Content <span className="cx-gradient-text">tools</span>
              </h1>
              <Text style={{ color: "#64748b", fontSize: 13 }}>
                Utilities and reports for content QA and compliance checks.
              </Text>
            </div>
          </div>

          <div className="cx-accent" style={{ margin: "18px 0 20px" }} />

          <Paragraph style={{ marginBottom: 16 }}>
            <Link href="/content" style={{ fontSize: 13, color: "#1d4ed8" }}>
              ← Content catalogue
            </Link>
          </Paragraph>

          <Card size="small" title="Reports & checks" styles={{ body: { padding: "16px 16px" } }}>
            <div style={{ display: "flex", flexDirection: "column", gap: 12 }}>
              <Tag color="blue" icon={<SafetyOutlined />} style={{ width: "fit-content" }}>
                Compliance
              </Tag>
              <Link href="/content/utils/nofollow-issues" style={{ display: "block" }}>
                <Button type="primary" size="large" block className="cx-btn-gradient" icon={<ArrowRightOutlined />} iconPosition="end">
                  Nofollow compliance
                </Button>
              </Link>
              <Text type="secondary" style={{ fontSize: 13, lineHeight: 1.55, display: "block" }}>
                List pages from the latest deterministic catalogue run where an internal link has nofollow,
                or an external link is missing nofollow (reads beta cards — same store daily tasks write).
              </Text>
              <Link href="/content/utils/import-indexability" style={{ display: "block", marginTop: 8 }}>
                <Button size="large" block icon={<ArrowRightOutlined />} iconPosition="end">
                  Import Google indexability
                </Button>
              </Link>
              <Text type="secondary" style={{ fontSize: 13, lineHeight: 1.55, display: "block" }}>
                Admin: one-time Excel/CSV fill of Is Indexable to Google (URL + 0/1). Ongoing updates
                happen during content catalogue / re-catalogue from the same HTML (S3 or ScrapingBee).
              </Text>
            </div>
          </Card>
        </Card>
      </div>
    </ConfigProvider>
  );
}
