"use client";

import React from "react";
import {
  Alert,
  Card,
  ConfigProvider,
  Typography,
  Select,
  Input,
  Button,
  Table,
  Space,
  Tag,
  Modal,
  List,
  Upload,
  message,
} from "antd";
import type { ColumnsType } from "antd/es/table";
import type { UploadFile } from "antd/es/upload/interface";
import { InboxOutlined, UploadOutlined } from "@ant-design/icons";
import axios from "axios";
import { getApiBase } from "@/src/lib/api";


type AdminRow = Record<string, any>;

type AdminFilter = {
  field: string;
  op: string;
  value: string;
};

type AdminQueryResponse = {
  columns: string[];
  rows: AdminRow[];
  total: number;
  limit: number;
  offset: number;
};

type IndexabilityImportResult = {
  dry_run?: boolean;
  apply?: boolean;
  rows_in_file?: number;
  matched_urls?: number;
  updated_pages?: number;
  unmatched_urls?: number;
  unmatched_sample?: string[];
  invalid_rows?: number;
  file?: string;
};

const ALLOWED_FIELDS = [
  "id",
  "page_id",
  "url",
  "canonical_url",
  "primary_category",
  "vertical",
  "template_type",
  "status_code",
  "has_coupons",
  "has_promotions",
  "brand_list",
  "product_list",
  "first_seen",
  "last_seen",
  "sessions",
  "airtable_id",
  "channel",
  "team",
  "brand",
  "catalogued",
  "page_status",
];

const DEFAULT_COLUMNS = [
  "page_id",
  "url",
  "primary_category",
  "vertical",
  "status_code",
  "has_coupons",
  "has_promotions",
  "sessions",
  "catalogued",
  "airtable_id",
  "page_status",
  "last_seen",
];

export default function AdminPage() {
  const [columns, setColumns] = React.useState<string[]>(DEFAULT_COLUMNS);
  const [filter, setFilter] = React.useState<AdminFilter>({
    field: "url",
    op: "contains",
    value: "",
  });
  const [loading, setLoading] = React.useState(false);
  const [data, setData] = React.useState<AdminQueryResponse | null>(null);
  const [listModal, setListModal] = React.useState<{
    open: boolean;
    title: string;
    items: string[];
  }>({ open: false, title: "", items: [] });

  const [idxFileList, setIdxFileList] = React.useState<UploadFile[]>([]);
  const [idxLoading, setIdxLoading] = React.useState(false);
  const [idxResult, setIdxResult] = React.useState<IndexabilityImportResult | null>(null);
  const [idxError, setIdxError] = React.useState<string | null>(null);

  const runIndexabilityImport = async (apply: boolean) => {
    const f = idxFileList[0]?.originFileObj;
    if (!f) {
      message.warning("Choose an Excel or CSV file first");
      return;
    }
    setIdxLoading(true);
    setIdxError(null);
    setIdxResult(null);
    try {
      const form = new FormData();
      form.append("file", f);
      const token =
        typeof window !== "undefined" ? localStorage.getItem("auth_token") || "" : "";
      const { data: res } = await axios.post<IndexabilityImportResult>(
        `${getApiBase()}/content-api/admin/import-indexability?apply=${apply ? "true" : "false"}`,
        form,
        {
          headers: { ...(token ? { Authorization: token } : {}) },
          withCredentials: true,
        },
      );
      setIdxResult(res);
      message.success(apply ? "Import applied" : "Dry-run complete");
    } catch (e: unknown) {
      const msg =
        axios.isAxiosError(e)
          ? (e.response?.data?.detail as string) || e.message
          : e instanceof Error
            ? e.message
            : "Request failed";
      setIdxError(String(msg));
    } finally {
      setIdxLoading(false);
    }
  };

  const runQuery = async () => {
    setLoading(true);
    try {
      const payload: any = {
        columns,
        limit: 200,
        offset: 0,
      };
      if (filter.value.trim()) {
        payload.filters = [filter];
      }
      payload.order_by = [{ field: "last_seen", direction: "desc" }];

      const res = await axios.post<AdminQueryResponse>(
        `${getApiBase()}/admin/query`,
        payload,
        {
          headers: {
            Authorization:
              typeof window !== "undefined"
                ? localStorage.getItem("auth_token") || ""
                : "",
          },
        }
      );
      setData(res.data);
    } catch (err) {
      console.error("Admin query failed", err);
    } finally {
      setLoading(false);
    }
  };

  React.useEffect(() => {
    runQuery();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  const tableColumns: ColumnsType<AdminRow> = (data?.columns || columns).map(
    (col) => ({
      title: col,
      dataIndex: col,
      key: col,
      render: (value: any) => {
        if (typeof value === "boolean") {
          return (
            <Tag color={value ? "green" : "default"}>
              {value ? "Yes" : "No"}
            </Tag>
          );
        }
        if (Array.isArray(value)) {
          if (value.length === 0) {
            return <span style={{ color: "#999" }}>—</span>;
          }
          const isClickable = col === "brand_list" || col === "product_list";
          const title = col === "brand_list" ? "Brands" : col === "product_list" ? "Products" : "Items";
          return isClickable ? (
            <Button
              size="small"
              type="primary"
              ghost
              shape="round"
              onClick={() =>
                setListModal({ open: true, title, items: value })
              }
            >
              {value.length} items
            </Button>
          ) : (
            <Tag color="blue">{value.length} items</Tag>
          );
        }
        if (value === null || value === undefined) {
          return <span style={{ color: "#999" }}>—</span>;
        }
        if (col === "sessions" && (value === null || value === undefined || value === "")) {
          return <span style={{ color: "#999" }}>—</span>;
        }
        return String(value);
      },
    })
  );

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
          maxWidth: 1400,
          margin: "0 auto",
        }}
      >
        <Typography.Title level={3} style={{ marginBottom: 16 }}>
          Admin – Read-only Queries
        </Typography.Title>
        <Typography.Paragraph
          type="secondary"
          style={{ marginBottom: 16 }}
        >
          Run safe, read-only queries against the SEM catalogue. This console
          only supports a whitelisted set of columns from{" "}
          <code>pages_sem_inventory</code> and enforces limits.
        </Typography.Paragraph>

        <Card title="Query Builder" size="small" style={{ marginBottom: 16 }}>
          <Space direction="vertical" style={{ width: "100%" }} size="middle">
            <div style={{ display: "flex", gap: 12, flexWrap: "wrap" }}>
              <div style={{ minWidth: 260 }}>
                <Typography.Text strong>Select columns</Typography.Text>
                <Select
                  mode="multiple"
                  allowClear
                  style={{ width: "100%", marginTop: 4 }}
                  value={columns}
                  options={ALLOWED_FIELDS.map((f) => ({
                    label: f,
                    value: f,
                  }))}
                  onChange={(vals) => setColumns(vals as string[])}
                />
              </div>

              <div style={{ minWidth: 260 }}>
                <Typography.Text strong>Filter</Typography.Text>
                <Space style={{ marginTop: 4 }}>
                  <Select
                    style={{ width: 160 }}
                    value={filter.field}
                    options={ALLOWED_FIELDS.map((f) => ({
                      label: f,
                      value: f,
                    }))}
                    onChange={(v) =>
                      setFilter((old) => ({ ...old, field: v }))
                    }
                  />
                  <Select
                    style={{ width: 120 }}
                    value={filter.op}
                    options={[
                      { label: "=", value: "eq" },
                      { label: "contains", value: "contains" },
                    ]}
                    onChange={(v) => setFilter((old) => ({ ...old, op: v }))}
                  />
                  <Input
                    placeholder="Value"
                    style={{ width: 200 }}
                    value={filter.value}
                    onChange={(e) =>
                      setFilter((old) => ({ ...old, value: e.target.value }))
                    }
                  />
                </Space>
              </div>
            </div>

            <div>
              <Button type="primary" onClick={runQuery} loading={loading}>
                Run query
              </Button>
            </div>
          </Space>
        </Card>

        <Card size="small" style={{ marginBottom: 16 }}>
          <Table
            rowKey={(_, idx) => String(idx)}
            columns={tableColumns}
            dataSource={data?.rows || []}
            loading={loading}
            pagination={false}
            size="small"
            scroll={{ x: true }}
          />
          {data && (
            <div style={{ marginTop: 8, color: "#888" }}>
              Showing {data.rows.length} of {data.total} rows (limit{" "}
              {data.limit})
            </div>
          )}
        </Card>

        <Card
          id="import-indexability"
          title="Import Google indexability (content catalogue)"
          size="small"
          style={{ marginBottom: 16 }}
        >
          <Typography.Paragraph type="secondary" style={{ marginBottom: 12 }}>
            One-time Excel/CSV fill of <code>content_pages.is_indexable</code>.
            Needs a URL column and a 0/1 (or Yes/No) indexability column.
          </Typography.Paragraph>
          <Upload.Dragger
            accept=".xlsx,.xls,.csv"
            maxCount={1}
            fileList={idxFileList}
            beforeUpload={() => false}
            onChange={({ fileList }) => setIdxFileList(fileList)}
            style={{ marginBottom: 12 }}
          >
            <p className="ant-upload-drag-icon">
              <InboxOutlined />
            </p>
            <p className="ant-upload-text">Drop Excel/CSV here, or click to browse</p>
            <p className="ant-upload-hint">Columns: URL + Is Indexable to Google / 0|1</p>
          </Upload.Dragger>
          <Space wrap>
            <Button
              loading={idxLoading}
              icon={<UploadOutlined />}
              onClick={() => runIndexabilityImport(false)}
            >
              Dry-run match
            </Button>
            <Button
              type="primary"
              loading={idxLoading}
              icon={<UploadOutlined />}
              onClick={() => runIndexabilityImport(true)}
            >
              Apply to database
            </Button>
          </Space>
          {idxError ? (
            <Alert type="error" showIcon style={{ marginTop: 12 }} message={idxError} />
          ) : null}
          {idxResult ? (
            <Alert
              type="success"
              showIcon
              style={{ marginTop: 12 }}
              message={idxResult.apply ? "Applied" : "Dry-run"}
              description={
                <div style={{ fontSize: 13 }}>
                  <div>Rows in file: {idxResult.rows_in_file ?? "—"}</div>
                  <div>Matched URLs: {idxResult.matched_urls ?? "—"}</div>
                  <div>Updated pages: {idxResult.updated_pages ?? "—"}</div>
                  <div>Unmatched URLs: {idxResult.unmatched_urls ?? "—"}</div>
                  {idxResult.unmatched_sample?.length ? (
                    <div style={{ marginTop: 8 }}>
                      Sample unmatched:
                      <ul style={{ margin: "4px 0 0", paddingLeft: 18 }}>
                        {idxResult.unmatched_sample.slice(0, 8).map((u) => (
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

        <Modal
          open={listModal.open}
          title={listModal.title}
          onCancel={() =>
            setListModal({ open: false, title: "", items: [] })
          }
          footer={
            <Button
              onClick={() =>
                setListModal({ open: false, title: "", items: [] })
              }
            >
              Close
            </Button>
          }
        >
          <List
            size="small"
            dataSource={listModal.items}
            renderItem={(it) => (
              <List.Item style={{ padding: "6px 0" }}>{it}</List.Item>
            )}
            locale={{ emptyText: "No items" }}
          />
        </Modal>
      </div>
    </ConfigProvider>
  );
}
