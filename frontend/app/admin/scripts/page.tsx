"use client";

import "@ant-design/v5-patch-for-react-19";
import React from "react";
import {
  Card, ConfigProvider, Typography, Select, Input, InputNumber, Switch,
  Button, Space, Tag, Alert, Empty, Tooltip,
} from "antd";
import { PlayCircleOutlined, ReloadOutlined } from "@ant-design/icons";
import axios from "axios";

const { Title, Text, Paragraph } = Typography;

const API_BASE = process.env.NEXT_PUBLIC_API_URL || "http://localhost:8000/sem-api";

type ArgSpec = {
  name: string;
  flag: string;
  type: "string" | "int" | "bool";
  help?: string;
  default?: unknown;
};

type ScriptSpec = {
  key: string;
  label: string;
  description: string;
  args: ArgSpec[];
};

type RecentRun = {
  run_id: string;
  script: string;
  status: string;
  started_at: number;
  finished_at: number | null;
  returncode: number | null;
  started_by: string | null;
};

type RunPoll = {
  run_id: string;
  script: string;
  status: string;
  returncode: number | null;
  command?: string[];
  next_offset: number;
  lines: string[];
};

function authHeaders(): Record<string, string> {
  const token = typeof window !== "undefined" ? localStorage.getItem("auth_token") || "" : "";
  const headers: Record<string, string> = {};
  if (token) headers.Authorization = token;
  return headers;
}

function statusColor(status: string): string {
  if (status === "running") return "processing";
  if (status === "done") return "success";
  if (status === "failed" || status === "timeout") return "error";
  return "default";
}

export default function AdminScriptsPage() {
  const [enabled, setEnabled] = React.useState<boolean | null>(null);
  const [environment, setEnvironment] = React.useState<string>("");
  const [forbidden, setForbidden] = React.useState<string | null>(null);
  const [scripts, setScripts] = React.useState<ScriptSpec[]>([]);
  const [recent, setRecent] = React.useState<RecentRun[]>([]);

  const [selected, setSelected] = React.useState<string | undefined>(undefined);
  const [argValues, setArgValues] = React.useState<Record<string, unknown>>({});

  const [running, setRunning] = React.useState(false);
  const [runId, setRunId] = React.useState<string | null>(null);
  const [runStatus, setRunStatus] = React.useState<string>("");
  const [returncode, setReturncode] = React.useState<number | null>(null);
  const [lines, setLines] = React.useState<string[]>([]);
  const offsetRef = React.useRef(0);
  const logRef = React.useRef<HTMLDivElement>(null);

  const selectedSpec = scripts.find((s) => s.key === selected);

  const loadRegistry = React.useCallback(async () => {
    try {
      const res = await axios.get(`${API_BASE}/admin/scripts`, {
        headers: authHeaders(),
        withCredentials: true,
      });
      setEnabled(Boolean(res.data?.enabled));
      setEnvironment(res.data?.environment || "");
      setScripts(res.data?.scripts || []);
      setRecent(res.data?.recent_runs || []);
      setForbidden(null);
    } catch (e: unknown) {
      const status = axios.isAxiosError(e) ? e.response?.status : undefined;
      if (status === 403) {
        const msg = axios.isAxiosError(e)
          ? (e.response?.data as { error?: string })?.error
          : undefined;
        setForbidden(msg || "Not available in this environment / requires admin.");
        setEnabled(false);
      } else {
        setForbidden("Failed to load script registry.");
      }
    }
  }, []);

  React.useEffect(() => {
    loadRegistry();
  }, [loadRegistry]);

  // When a script is picked, seed defaults.
  React.useEffect(() => {
    if (!selectedSpec) return;
    const seed: Record<string, unknown> = {};
    for (const a of selectedSpec.args) {
      if (a.type === "bool") seed[a.name] = Boolean(a.default);
      else if (a.default !== undefined && a.default !== null) seed[a.name] = a.default;
      else seed[a.name] = a.type === "int" ? undefined : "";
    }
    setArgValues(seed);
  }, [selected]); // eslint-disable-line react-hooks/exhaustive-deps

  // Poll a live run.
  React.useEffect(() => {
    if (!runId) return;
    let active = true;
    let timer: ReturnType<typeof setTimeout> | null = null;

    const poll = async () => {
      try {
        const res = await axios.get<RunPoll>(
          `${API_BASE}/admin/scripts/runs/${runId}?since=${offsetRef.current}`,
          { headers: authHeaders(), withCredentials: true },
        );
        if (!active) return;
        const data = res.data;
        if (data.lines && data.lines.length) {
          setLines((prev) => [...prev, ...data.lines]);
        }
        offsetRef.current = data.next_offset;
        setRunStatus(data.status);
        setReturncode(data.returncode);
        if (data.status === "running") {
          timer = setTimeout(poll, 1500);
        } else {
          setRunning(false);
          loadRegistry();
        }
      } catch {
        if (!active) return;
        timer = setTimeout(poll, 3000);
      }
    };
    poll();

    return () => {
      active = false;
      if (timer) clearTimeout(timer);
    };
  }, [runId, loadRegistry]);

  // Auto-scroll log to bottom on new lines.
  React.useEffect(() => {
    if (logRef.current) logRef.current.scrollTop = logRef.current.scrollHeight;
  }, [lines]);

  const onRun = async () => {
    if (!selectedSpec) return;
    setRunning(true);
    setLines([]);
    setRunStatus("running");
    setReturncode(null);
    offsetRef.current = 0;
    setRunId(null);
    try {
      const res = await axios.post(
        `${API_BASE}/admin/scripts/run`,
        { script: selectedSpec.key, args: argValues },
        { headers: authHeaders(), withCredentials: true },
      );
      setRunId(res.data.run_id);
    } catch (e: unknown) {
      const msg = axios.isAxiosError(e)
        ? (e.response?.data as { error?: string })?.error
        : undefined;
      setLines([`!! ${msg || "Failed to start script."}`]);
      setRunStatus("failed");
      setRunning(false);
    }
  };

  const renderArg = (a: ArgSpec) => {
    const v = argValues[a.name];
    let control: React.ReactNode;
    if (a.type === "bool") {
      control = (
        <Switch
          checked={Boolean(v)}
          onChange={(checked) => setArgValues((p) => ({ ...p, [a.name]: checked }))}
        />
      );
    } else if (a.type === "int") {
      control = (
        <InputNumber
          value={v as number | undefined}
          onChange={(val) => setArgValues((p) => ({ ...p, [a.name]: val }))}
          style={{ width: 160 }}
        />
      );
    } else {
      control = (
        <Input
          value={(v as string) ?? ""}
          onChange={(e) => setArgValues((p) => ({ ...p, [a.name]: e.target.value }))}
          placeholder={a.flag}
          style={{ width: 280 }}
        />
      );
    }
    return (
      <div key={a.name} style={{ display: "flex", alignItems: "center", gap: 12, marginBottom: 10 }}>
        <div style={{ minWidth: 120 }}>
          <Text strong>{a.name}</Text>{" "}
          <Tag style={{ marginLeft: 4 }}>{a.flag}</Tag>
        </div>
        {control}
        {a.help ? <Text type="secondary" style={{ fontSize: 12 }}>{a.help}</Text> : null}
      </div>
    );
  };

  return (
    <ConfigProvider>
      <div style={{ maxWidth: 920, margin: "0 auto", padding: "24px 16px" }}>
        <Space align="center" style={{ justifyContent: "space-between", width: "100%" }}>
          <Title level={3} style={{ margin: 0 }}>Script runner</Title>
          <Tooltip title="Refresh">
            <Button icon={<ReloadOutlined />} onClick={loadRegistry} />
          </Tooltip>
        </Space>
        <Paragraph type="secondary" style={{ marginTop: 8 }}>
          Run committed one-off maintenance scripts inside the VPC (fast DB
          access). Registry only — admin + staging gated.
          {environment ? <> Environment: <Tag>{environment}</Tag></> : null}
        </Paragraph>

        {forbidden ? (
          <Alert type="warning" showIcon message={forbidden} style={{ marginBottom: 16 }} />
        ) : null}

        {enabled ? (
          <>
            <Card title="Run a script" style={{ marginBottom: 16 }}>
              <Space direction="vertical" style={{ width: "100%" }} size="middle">
                <Select
                  placeholder="Select a script"
                  style={{ width: "100%", maxWidth: 480 }}
                  value={selected}
                  onChange={setSelected}
                  options={scripts.map((s) => ({ label: s.label, value: s.key }))}
                />
                {selectedSpec ? (
                  <>
                    <Text type="secondary">{selectedSpec.description}</Text>
                    <div>{selectedSpec.args.map(renderArg)}</div>
                    <Button
                      type="primary"
                      icon={<PlayCircleOutlined />}
                      loading={running}
                      onClick={onRun}
                    >
                      Run
                    </Button>
                  </>
                ) : null}
              </Space>
            </Card>

            {(runId || lines.length > 0) ? (
              <Card
                title={
                  <Space>
                    <span>Output</span>
                    {runStatus ? <Tag color={statusColor(runStatus)}>{runStatus}</Tag> : null}
                    {returncode !== null ? <Text type="secondary">exit {returncode}</Text> : null}
                  </Space>
                }
                style={{ marginBottom: 16 }}
              >
                <div
                  ref={logRef}
                  style={{
                    fontFamily: "monospace",
                    fontSize: 12,
                    whiteSpace: "pre-wrap",
                    background: "#0b0b0b",
                    color: "#e6e6e6",
                    padding: 12,
                    borderRadius: 6,
                    maxHeight: 420,
                    overflowY: "auto",
                  }}
                >
                  {lines.length ? lines.join("\n") : "Waiting for output..."}
                </div>
              </Card>
            ) : null}

            <Card title="Recent runs">
              {recent.length ? (
                <Space direction="vertical" style={{ width: "100%" }}>
                  {recent.map((r) => (
                    <div
                      key={r.run_id}
                      style={{ display: "flex", alignItems: "center", gap: 12 }}
                    >
                      <Tag color={statusColor(r.status)}>{r.status}</Tag>
                      <Text code>{r.script}</Text>
                      <Text type="secondary" style={{ fontSize: 12 }}>
                        {new Date(r.started_at * 1000).toLocaleString()}
                      </Text>
                      {r.started_by ? (
                        <Text type="secondary" style={{ fontSize: 12 }}>{r.started_by}</Text>
                      ) : null}
                    </div>
                  ))}
                </Space>
              ) : (
                <Empty description="No runs yet" image={Empty.PRESENTED_IMAGE_SIMPLE} />
              )}
            </Card>
          </>
        ) : null}
      </div>
    </ConfigProvider>
  );
}
