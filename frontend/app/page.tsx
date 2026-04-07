import Link from "next/link";
import { Button, Space, Typography } from "antd";

export default function RootPage() {
  return (
    <div style={{ padding: "64px 24px", maxWidth: 1000, margin: "0 auto", textAlign: "center" }}>
      <Typography.Title level={2} style={{ marginBottom: 8 }}>
        Catalogue
      </Typography.Title>
      <Typography.Paragraph type="secondary" style={{ marginBottom: 24 }}>
        Choose a dashboard.
      </Typography.Paragraph>
      <Space size={12}>
        <Link href="/sem">
          <Button type="primary">SEM Catalogue</Button>
        </Link>
        <Link href="/content">
          <Button>Content Catalogue</Button>
        </Link>
      </Space>
    </div>
  );
}
