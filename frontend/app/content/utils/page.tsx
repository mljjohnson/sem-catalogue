"use client";

import "@ant-design/v5-patch-for-react-19";
import Link from "next/link";
import { Button, Card, ConfigProvider, Typography } from "antd";
import { ArrowRightOutlined } from "@ant-design/icons";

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
        <Typography.Title level={2} style={{ margin: "0 0 8px" }}>
          Content tools
        </Typography.Title>
        <Paragraph type="secondary" style={{ marginBottom: 20, maxWidth: 520 }}>
          Utilities and reports for the content catalogue. Each tool has its own page under{" "}
          <code style={{ fontSize: 13 }}>/content/utils/…</code>
        </Paragraph>
        <Paragraph style={{ marginBottom: 24 }}>
          <Link href="/content" style={{ fontSize: 14 }}>
            ← Content catalogue
          </Link>
        </Paragraph>

        <Card size="small" className="elevate fade-in" title="Reports & checks">
          <div style={{ display: "flex", flexDirection: "column", gap: 10 }}>
            <Link href="/content/utils/nofollow-issues" style={{ display: "block" }}>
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
              List pages (latest extract) where an internal link has nofollow, or an external link is missing
              nofollow — same rules as the detail view.
            </Text>
          </div>
        </Card>
      </div>
    </ConfigProvider>
  );
}
