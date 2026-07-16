"use client";

import "@ant-design/v5-patch-for-react-19";
import React from "react";
import {
  Alert, Button, Card, ConfigProvider, Input, Select, Space, Table, Tag, Typography, Upload,
} from "antd";
import type { UploadFile } from "antd/es/upload";
import { CloudUploadOutlined, PlayCircleOutlined, ReloadOutlined } from "@ant-design/icons";
import axios from "axios";
import { getApiBase } from "@/src/lib/api";

const { Title, Text, Paragraph } = Typography;
const TOKEN_KEY = "admin_api_token";

type BundledTable = {
  table: string;
  rows: number | null;
  schema_present: boolean;
  data_files: string[];
  data_present: boolean;
  target_exists: boolean;
  target_rows: number;
};

type BundledResponse = {
  scope: string;
  seeds_dir: string;
  manifest_present: boolean;
  tables: BundledTable[];
};

type ProdGapTable = BundledTable & {
  scope?: string;
  seed_scope?: string | null;
};

type ProdGapResponse = {
  description: string;
  tables: ProdGapTable[];
  missing_on_target: number;
  bundled_data_tables: number;
  staging_configured?: boolean;
  data_strategy?: string;
};

type RunPoll = {
  run_id: string;
  kind: string;
  status: string;
  next_offset: number;
  lines: string[];
  result?: unknown;
  error?: string;
};

function adminHeaders(): Record<string, string> {
  const token = typeof window !== "undefined" ? localStorage.getItem(TOKEN_KEY) || "" : "";
  return token ? { "X-Admin-Token": token } : {};
}

function statusColor(status: string): string {
  if (status === "running") return "processing";
  if (status === "done") return "success";
  if (status === "failed") return "error";
  return "default";
}

export default function AdminMigrationPage() {
  const [token, setToken] = React.useState("");
  const [scope, setScope] = React.useState("content");
  const [bundled, setBundled] = React.useState<BundledResponse | null>(null);
  const [prodGap, setProdGap] = React.useState<ProdGapResponse | null>(null);
  const [error, setError] = React.useState<string | null>(null);
  const [selectedTables, setSelectedTables] = React.useState<string[]>([]);
  const [uploadTable, setUploadTable] = React.useState<string | undefined>();
  const [fileList, setFileList] = React.useState<UploadFile[]>([]);
  const [running, setRunning] = React.useState(false);
  const [runId, setRunId] = React.useState<string | null>(null);
  const [runStatus, setRunStatus] = React.useState("");
  const [lines, setLines] = React.useState<string[]>([]);
  const offsetRef = React.useRef(0);

  React.useEffect(() => {
    setToken(localStorage.getItem(TOKEN_KEY) || "");
  }, []);

  const saveToken = () => {
    localStorage.setItem(TOKEN_KEY, token.trim());
  };

  const loadBundled = React.useCallback(async () => {
    setError(null);
    try {
      const res = await axios.get<BundledResponse>(
        `${getApiBase()}/admin/migration/bundled?scope=${scope}`,
        { headers: adminHeaders() },
      );
      setBundled(res.data);
      setSelectedTables(res.data.tables.map((t) => t.table));
    } catch (e: unknown) {
      const msg = axios.isAxiosError(e)
        ? (e.response?.data as { error?: string })?.error
        : undefined;
      setError(msg || "Failed to load bundled seeds.");
      setBundled(null);
    }
  }, [scope]);

  const loadProdGap = React.useCallback(async () => {
    try {
      const res = await axios.get<ProdGapResponse>(
        `${getApiBase()}/admin/migration/prod-gap`,
        { headers: adminHeaders() },
      );
      setProdGap(res.data);
    } catch {
      setProdGap(null);
    }
  }, []);

  React.useEffect(() => {
    if (token) {
      loadBundled();
      loadProdGap();
    }
  }, [token, loadBundled, loadProdGap]);

  React.useEffect(() => {
    if (!runId) return;
    let active = true;
    let timer: ReturnType<typeof setTimeout> | null = null;
    const poll = async () => {
      try {
        const res = await axios.get<RunPoll>(
          `${getApiBase()}/admin/migration/runs/${runId}?since=${offsetRef.current}`,
          { headers: adminHeaders() },
        );
        if (!active) return;
        if (res.data.lines?.length) setLines((p) => [...p, ...res.data.lines]);
        offsetRef.current = res.data.next_offset;
        setRunStatus(res.data.status);
        if (res.data.status === "running") timer = setTimeout(poll, 1500);
        else {
          setRunning(false);
          loadBundled();
          loadProdGap();
        }
      } catch {
        if (active) timer = setTimeout(poll, 3000);
      }
    };
    poll();
    return () => {
      active = false;
      if (timer) clearTimeout(timer);
    };
  }, [runId, loadBundled, loadProdGap]);

  const startRun = async (kind: "apply" | "upload" | "prod-gap", body?: FormData) => {
    setRunning(true);
    setLines([]);
    setRunStatus("running");
    offsetRef.current = 0;
    setRunId(null);
    try {
      let res;
      if (kind === "apply") {
        res = await axios.post(
          `${getApiBase()}/admin/migration/apply-bundled`,
          { scope, tables: selectedTables.length ? selectedTables : null },
          { headers: { ...adminHeaders(), "Content-Type": "application/json" } },
        );
      } else if (kind === "prod-gap") {
        res = await axios.post(
          `${getApiBase()}/admin/migration/apply-prod-gap`,
          {},
          { headers: { ...adminHeaders(), "Content-Type": "application/json" } },
        );
      } else {
        res = await axios.post(
          `${getApiBase()}/admin/migration/upload-sql${uploadTable ? `?table=${encodeURIComponent(uploadTable)}` : ""}`,
          body,
          { headers: { ...adminHeaders(), "Content-Type": "multipart/form-data" } },
        );
      }
      setRunId(res.data.run_id);
    } catch (e: unknown) {
      const msg = axios.isAxiosError(e)
        ? (e.response?.data as { error?: string })?.error
        : undefined;
      setLines([`!! ${msg || "Request failed."}`]);
      setRunStatus("failed");
      setRunning(false);
    }
  };

  const prodGapColumns = [
    { title: "Table", dataIndex: "table", key: "table" },
    {
      title: "Group",
      dataIndex: "scope",
      key: "scope",
      render: (v: string) => <Tag>{v}</Tag>,
    },
    {
      title: "Seed data",
      key: "seed",
      render: (_: unknown, r: ProdGapTable) =>
        r.data_present
          ? `${r.rows != null ? r.rows.toLocaleString() : "?"} rows (local export)`
          : "upload or staging",
    },
    {
      title: "Target",
      key: "target",
      render: (_: unknown, r: ProdGapTable) =>
        r.target_exists ? `${r.target_rows.toLocaleString()} rows` : <Tag color="red">missing</Tag>,
    },
  ];

  const columns = [
    { title: "Table", dataIndex: "table", key: "table" },
    {
      title: "Bundled rows",
      dataIndex: "rows",
      key: "rows",
      render: (v: number | null) => (v != null ? v.toLocaleString() : "—"),
    },
    {
      title: "Files",
      key: "files",
      render: (_: unknown, r: BundledTable) => (
        <Space size={4} wrap>
          <Tag color={r.schema_present ? "green" : "default"}>schema</Tag>
          <Tag color={r.data_present ? "green" : "default"}>{r.data_files.length} data</Tag>
        </Space>
      ),
    },
    {
      title: "Target",
      key: "target",
      render: (_: unknown, r: BundledTable) =>
        r.target_exists ? `${r.target_rows.toLocaleString()} rows` : "missing",
    },
  ];

  return (
    <ConfigProvider>
      <div style={{ maxWidth: 960, margin: "0 auto", padding: "24px 16px" }}>
        <Title level={3}>DB migration</Title>
        <Paragraph type="secondary">
          Schema and column drift for prod-gap tables. Data loads via staging copy
          (<Text code>STAGING_MYSQL_*</Text>) or SQL upload — bundled seed files are
          no longer stored in git.
        </Paragraph>

        <Card title="Admin token" style={{ marginBottom: 16 }} size="small">
          <Space>
            <Input.Password
              value={token}
              onChange={(e) => setToken(e.target.value)}
              placeholder="ADMIN_API_TOKEN"
              style={{ width: 320 }}
            />
            <Button onClick={saveToken}>Save</Button>
          </Space>
        </Card>

        {error ? <Alert type="error" showIcon message={error} style={{ marginBottom: 16 }} /> : null}

        <Card
          title="Prod gap — all missing tables (19)"
          extra={
            <Button icon={<ReloadOutlined />} onClick={loadProdGap} disabled={!token} />
          }
          style={{ marginBottom: 16 }}
        >
          <Paragraph type="secondary" style={{ marginBottom: 12 }}>
            {prodGap?.description || "Tables in staging but absent from the prod dump."}
            {" "}
            <strong>content</strong> = catalogue UI;
            {" "}<strong>sem</strong> = ads traffic + brand coverage;
            {" "}<strong>ops</strong> = admin users + task control.
            {" "}
            One click creates missing tables (SQLAlchemy / staging DDL), applies column
            drift, and loads row data when staging credentials or local seed files are
            available.
          </Paragraph>
          {prodGap ? (
            <Alert
              type={
                prodGap.staging_configured || prodGap.bundled_data_tables > 0
                  ? prodGap.missing_on_target
                    ? "warning"
                    : "success"
                  : "warning"
              }
              showIcon
              style={{ marginBottom: 12 }}
              message={
                prodGap.missing_on_target
                  ? `${prodGap.missing_on_target} table(s) still missing on target DB`
                  : "All 19 prod-gap tables exist on target"
              }
              description={
                prodGap.data_strategy ||
                `${prodGap.bundled_data_tables} table(s) have seed files in the repo.`
              }
            />
          ) : null}
          <Table
            size="small"
            rowKey="table"
            dataSource={prodGap?.tables || []}
            columns={prodGapColumns}
            pagination={false}
          />
          <Button
            type="primary"
            size="large"
            icon={<PlayCircleOutlined />}
            loading={running}
            style={{ marginTop: 12 }}
            onClick={() => startRun("prod-gap")}
            disabled={!token}
          >
            Create all tables + load data (one click)
          </Button>
        </Card>

        <Card
          title="Local seed files (optional export)"
          extra={
            <Space>
              <Select
                value={scope}
                onChange={setScope}
                options={[
                  {
                    value: "content",
                    label: "content — catalogue (7 tables)",
                  },
                  {
                    value: "sem",
                    label: "sem — ads traffic, prodcat, prompts (4)",
                  },
                  {
                    value: "ops",
                    label: "ops — admin users, task control (3)",
                  },
                  {
                    value: "new",
                    label: "new — brand_overrides, mentions, sem_engine_trials, user_preferences (5)",
                  },
                  {
                    value: "all",
                    label: "all — all 19 prod-gap tables",
                  },
                ]}
                style={{ width: 320 }}
              />
              <Button icon={<ReloadOutlined />} onClick={loadBundled} />
            </Space>
          }
          style={{ marginBottom: 16 }}
        >
          <Paragraph type="secondary" style={{ marginBottom: 12, fontSize: 12 }}>
            Prod migration seeds were removed from git. Export with{" "}
            <Text code>export_migration_files.py</Text> on a machine that can reach staging,
            then apply here — or use SQL upload below.
          </Paragraph>
          <Table
            size="small"
            rowKey="table"
            dataSource={bundled?.tables || []}
            columns={columns}
            pagination={false}
            rowSelection={{
              selectedRowKeys: selectedTables,
              onChange: (keys) => setSelectedTables(keys as string[]),
            }}
          />
          <Button
            type="primary"
            icon={<PlayCircleOutlined />}
            loading={running}
            style={{ marginTop: 12 }}
            onClick={() => startRun("apply")}
            disabled={!token}
          >
            Apply selected tables (local seeds only)
          </Button>
        </Card>

        <Card title="Upload SQL file" style={{ marginBottom: 16 }} size="small">
          <Space direction="vertical" style={{ width: "100%" }}>
            <Select
              allowClear
              placeholder="Table (optional label)"
              style={{ width: 280 }}
              value={uploadTable}
              onChange={setUploadTable}
              options={(prodGap?.tables || bundled?.tables || []).map((t) => ({
                value: t.table,
                label: t.table,
              }))}
            />
            <Upload
              beforeUpload={(file) => {
                setFileList([file]);
                return false;
              }}
              onRemove={() => setFileList([])}
              fileList={fileList}
              maxCount={1}
              accept=".sql,.gz"
            >
              <Button icon={<CloudUploadOutlined />}>Select .sql or .sql.gz</Button>
            </Upload>
            <Button
              type="primary"
              loading={running}
              disabled={!token || fileList.length === 0}
              onClick={() => {
                const fd = new FormData();
                fd.append("file", fileList[0] as unknown as Blob);
                startRun("upload", fd);
              }}
            >
              Upload and execute
            </Button>
            <Text type="secondary" style={{ fontSize: 12 }}>
              Use for large tables (e.g. content_beta_runs) or one-off data restores.
            </Text>
          </Space>
        </Card>

        {(runId || lines.length > 0) && (
          <Card
            title={
              <Space>
                Output
                {runStatus ? <Tag color={statusColor(runStatus)}>{runStatus}</Tag> : null}
              </Space>
            }
          >
            <pre style={{ fontSize: 12, maxHeight: 360, overflow: "auto", margin: 0 }}>
              {lines.join("\n") || "Waiting..."}
            </pre>
          </Card>
        )}
      </div>
    </ConfigProvider>
  );
}
