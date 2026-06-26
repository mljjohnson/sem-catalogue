"use client";

import "@ant-design/v5-patch-for-react-19";
import Link from "next/link";
import { Button, Card, ConfigProvider, Tag, Typography } from "antd";
import { ArrowRightOutlined, ToolOutlined, SafetyOutlined } from "@ant-design/icons";

const { Paragraph, Text } = Typography;

/**
 * Hub for one-off content catalogue tools and reports. Add new entries here as more utils ship.
 */
export default function ContentUtilsPage() {
  return (
    <ConfigProvider
      theme={{
        token: {
          colorBgLayout: "#ffffff",
          colorPrimary: "#FF512F",
          colorBorderSecondary: "#eef0f4",
          borderRadiusLG: 12,
          padding: 12,
        },
      }}
    >
      <div style={{ padding: "60px 24px 24px", maxWidth: 720, margin: "0 auto" }}>
        <div className="hero" style={{ marginTop: 20, marginBottom: 18 }}>
          <div
            style={{
              width: 64,
              height: 64,
              borderRadius: 999,
              display: "grid",
              placeItems: "center",
              color: "#fff",
              background: "linear-gradient(90deg, #F7971E 0%, #FF512F 50%, #DD2476 100%)",
            }}
          >
            <ToolOutlined style={{ fontSize: 30 }} />
          </div>
          <Typography.Title level={2} style={{ margin: "0" }}>
            Content tools
          </Typography.Title>
          <Paragraph type="secondary" style={{ marginBottom: 0, maxWidth: 560, textAlign: "center" }}>
            Utilities and reports for content QA and compliance checks.
          </Paragraph>
        </div>

        <Paragraph style={{ marginBottom: 16 }}>
          <Link href="/content-v1" style={{ fontSize: 14 }}>
            ← Content catalogue
          </Link>
        </Paragraph>

        <Card size="small" className="elevate fade-in" title="Reports & checks" style={{ borderRadius: 14 }}>
          <div style={{ display: "flex", flexDirection: "column", gap: 12 }}>
            <Tag color="volcano" icon={<SafetyOutlined />} style={{ width: "fit-content" }}>
              Compliance
            </Tag>
            <Link href="/content-v1/utils/nofollow-issues" style={{ display: "block" }}>
              <Button
                type="primary"
                size="large"
                block
                className="gradient-btn"
                icon={<ArrowRightOutlined />}
                iconPosition="end"
              >
                Nofollow compliance
              </Button>
            </Link>
            <Text type="secondary" style={{ fontSize: 13, lineHeight: 1.55, display: "block" }}>
              List pages from the latest extract where an internal link has nofollow, or an external link
              is missing nofollow (same logic as detail view flags).
            </Text>
          </div>
        </Card>
      </div>
    </ConfigProvider>
  );
}
