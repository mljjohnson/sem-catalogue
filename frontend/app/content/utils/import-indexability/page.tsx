"use client";

import React from "react";
import "@ant-design/v5-patch-for-react-19";
import {
  Alert,
  Button,
  Card,
  ConfigProvider,
  Space,
  Typography,
  Upload,
  message,
} from "antd";
import { InboxOutlined, UploadOutlined } from "@ant-design/icons";
import type { UploadFile } from "antd/es/upload/interface";
import Link from "next/link";
import axios from "axios";
import { getApiBase } from "../../../../src/lib/api";
import RequireAdmin from "../../../../src/components/RequireAdmin";

const { Paragraph, Text } = Typography;

type ImportResult = {
  dry_run?: boolean;
  apply?: boolean;
  rows_in_file?: number;
  matched_urls?: number;
  updated_pages?: number;
  unmatched_urls?: number;
  unmatched_sample?: string[];
  invalid_rows?: number;
  file?: string;
  columns?: string[];
  detail?: string;
};

function ImportIndexabilityInner() {
  const [fileList, setFileList] = React.useState<UploadFile[]>([]);
  const [loading, setLoading] = React.useState(false);
  const [result, setResult] = React.useState<ImportResult | null>(null);
  const [error, setError] = React.useState<string | null>(null);

  const run = async (apply: boolean) => {
    const f = fileList[0]?.originFileObj;
    if (!f) {
      message.warning("Choose an Excel or CSV file first");
      return;
    }
    setLoading(true);
    setError(null);
    setResult(null);
    try {
      const form = new FormData();
      form.append("file", f);
      const token = typeof window !== "undefined" ? localStorage.getItem("auth_token") || "" : "";
      const { data } = await axios.post<ImportResult>(
        `${getApiBase()}/content-api/admin/import-indexability?apply=${apply ? "true" : "false"}`,
        form,
        {
          headers: {
            ...(token ? { Authorization: token } : {}),
          },
          withCredentials: true,
        },
      );
      setResult(data);
      message.success(apply ? "Import applied" : "Dry-run complete");
    } catch (e: unknown) {
      const msg =
        axios.isAxiosError(e)
          ? (e.response?.data?.detail as string) || e.message
          : e instanceof Error
            ? e.message
            : "Request failed";
      setError(String(msg));
    } finally {
      setLoading(false);
    }
  };

  return (
    <ConfigProvider theme={{ token: { colorPrimary: "#1d4ed8", borderRadius: 10 } }}>
      <div className="cx-scope" style={{ maxWidth: 720, margin: "0 auto", padding: "28px 24px 48px" }}>
        <Card className="cx-card" styles={{ body: { padding: "24px 20px" } }}>
          <h1 style={{ margin: 0, fontSize: 24, fontWeight: 800, letterSpacing: "-0.02em", color: "#0f172a" }}>
            Import <span className="cx-gradient-text">indexability</span>
          </h1>
          <Paragraph type="secondary" style={{ marginTop: 8, marginBottom: 0 }}>
            One-time fill of <Text code>Is Indexable to Google</Text> on content catalogue pages.
            Spreadsheet needs a URL column and a 0/1 (or Yes/No) indexability column. Matching uses
            normalized URL against <Text code>content_pages</Text>.
          </Paragraph>
          <div style={{ marginTop: 10 }}>
            <Link href="/content/utils" style={{ fontSize: 13, color: "#1d4ed8" }}>
              ← Content tools
            </Link>
          </div>
          <div className="cx-accent" style={{ margin: "18px 0 16px" }} />

          <Upload.Dragger
            accept=".xlsx,.xls,.csv"
            maxCount={1}
            fileList={fileList}
            beforeUpload={() => false}
            onChange={({ fileList: fl }) => setFileList(fl)}
          >
            <p className="ant-upload-drag-icon">
              <InboxOutlined />
            </p>
            <p className="ant-upload-text">Drop Excel/CSV here, or click to browse</p>
            <p className="ant-upload-hint">Columns: URL + is_indexable / indexable / 0|1</p>
          </Upload.Dragger>

          <Space style={{ marginTop: 16 }} wrap>
            <Button loading={loading} icon={<UploadOutlined />} onClick={() => run(false)}>
              Dry-run match
            </Button>
            <Button
              type="primary"
              className="cx-btn-gradient"
              loading={loading}
              icon={<UploadOutlined />}
              onClick={() => run(true)}
            >
              Apply to database
            </Button>
          </Space>

          {error ? <Alert type="error" showIcon style={{ marginTop: 16 }} message={error} /> : null}

          {result ? (
            <Alert
              type="success"
              showIcon
              style={{ marginTop: 16 }}
              message={result.apply ? "Applied" : "Dry-run"}
              description={
                <div style={{ fontSize: 13 }}>
                  <div>Rows in file: {result.rows_in_file ?? "—"}</div>
                  <div>Matched URLs: {result.matched_urls ?? "—"}</div>
                  <div>Updated pages: {result.updated_pages ?? "—"}</div>
                  <div>Unmatched URLs: {result.unmatched_urls ?? "—"}</div>
                  {result.unmatched_sample?.length ? (
                    <div style={{ marginTop: 8 }}>
                      Sample unmatched:
                      <ul style={{ margin: "4px 0 0", paddingLeft: 18 }}>
                        {result.unmatched_sample.slice(0, 8).map((u) => (
                          <li key={u} style={{ wordBreak: "break-all" }}>
                            {u}
                          </li>
                        ))}
                      </ul>
                    </div>
                  ) : null}
                </div>
              }
            />
          ) : null}
        </Card>
      </div>
    </ConfigProvider>
  );
}

export default function ImportIndexabilityPage() {
  return (
    <RequireAdmin>
      <ImportIndexabilityInner />
    </RequireAdmin>
  );
}
