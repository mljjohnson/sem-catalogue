"use client";

import "@ant-design/v5-patch-for-react-19";
import React from "react";
import { Card, Typography, Tag, Space, Tabs, Collapse, Empty, message, Spin } from "antd";
import { NavBar } from "../page";

const { Text, Title, Paragraph } = Typography;

const API_BASE = process.env.NEXT_PUBLIC_API_URL || "http://localhost:8000/sem-api";

type PathAddendum = {
  page_type: string;
  vertical: string;
  addendum: string;
};

type PromptStage = {
  base_prompt: string;
  base_description: string;
  paths: PathAddendum[];
};

type PromptStructure = {
  extract: PromptStage;
  validate: PromptStage;
};

// Renders a system-prompt block in a dark mono panel — same style as the
// pipeline modal, kept consistent so users recognise "this is prompt text".
function PromptBlock({ text }: { text: string }) {
  return (
    <pre style={{
      margin: 0, padding: "14px 16px",
      background: "#0f172a", color: "#e2e8f0",
      borderRadius: 10, fontSize: 12,
      fontFamily: "var(--font-geist-mono)",
      lineHeight: 1.6, whiteSpace: "pre-wrap", wordBreak: "break-word",
      maxHeight: 480, overflowY: "auto",
    }}>
      {text}
    </pre>
  );
}

function StageView({ stage }: { stage: PromptStage }) {
  return (
    <Space direction="vertical" size={20} style={{ width: "100%" }}>
      {/* Global / BASE card */}
      <Card
        size="small"
        styles={{ body: { padding: "16px 20px" } }}
        style={{ borderColor: "#c7d2fe", background: "#fafbff" }}
      >
        <div style={{ display: "flex", alignItems: "center", gap: 10, marginBottom: 8 }}>
          <Tag color="purple" style={{ margin: 0, fontWeight: 700 }}>GLOBAL</Tag>
          <Title level={4} style={{ margin: 0, fontSize: 16, color: "#1e1b4b" }}>
            Base prompt
          </Title>
          <Tag style={{ marginLeft: "auto" }}>{stage.base_prompt.length.toLocaleString()} chars</Tag>
        </div>
        <Paragraph style={{ fontSize: 12, color: "#475569", marginBottom: 12 }}>
          {stage.base_description}
        </Paragraph>
        <PromptBlock text={stage.base_prompt} />
      </Card>

      {/* Path addendums */}
      {stage.paths.length === 0 ? (
        <Card size="small" style={{ borderColor: "#e2e8f0" }} styles={{ body: { padding: 20 } }}>
          <Empty
            image={Empty.PRESENTED_IMAGE_SIMPLE}
            description={
              <Text type="secondary" style={{ fontSize: 13 }}>
                No path addendums configured yet — every (vertical, page type)
                runs against the base prompt.
              </Text>
            }
          />
        </Card>
      ) : (
        <Card
          size="small"
          title={
            <Space>
              <Tag color="blue" style={{ margin: 0 }}>PATHS</Tag>
              <Text strong style={{ fontSize: 14 }}>Per-path addendums ({stage.paths.length})</Text>
            </Space>
          }
          style={{ borderColor: "#e2e8f0" }}
          styles={{ body: { padding: 0 } }}
        >
          <Collapse
            ghost
            items={stage.paths.map((p, i) => ({
              key: String(i),
              label: (
                <Space>
                  <Text strong style={{ fontSize: 13 }}>{p.vertical}</Text>
                  <Text type="secondary" style={{ fontSize: 12 }}>·</Text>
                  <code style={{
                    fontFamily: "var(--font-geist-mono)", fontSize: 12,
                    background: "#f1f5f9", border: "1px solid #e2e8f0",
                    borderRadius: 4, padding: "1px 6px",
                  }}>{p.page_type}</code>
                  <Tag style={{ marginLeft: 8, fontSize: 10 }}>
                    +{p.addendum.length.toLocaleString()} chars
                  </Tag>
                </Space>
              ),
              children: (
                <div style={{ padding: "0 16px 16px" }}>
                  <Paragraph style={{ fontSize: 12, color: "#475569", marginBottom: 8 }}>
                    Appended to the base prompt above whenever a URL of vertical{" "}
                    <b>{p.vertical}</b> and page type <code>{p.page_type}</code> is processed.
                  </Paragraph>
                  <PromptBlock text={p.addendum} />
                </div>
              ),
            }))}
          />
        </Card>
      )}
    </Space>
  );
}

export default function PromptsInspectorPage() {
  const [data, setData] = React.useState<PromptStructure | null>(null);
  const [loading, setLoading] = React.useState(true);

  React.useEffect(() => {
    fetch(`${API_BASE}/content-api/prompts/structure`)
      .then(async (r) => { if (!r.ok) throw new Error(`HTTP ${r.status}`); return r.json(); })
      .then(setData)
      .catch((e) => {
        console.error(e);
        message.error("Failed to load prompt structure");
      })
      .finally(() => setLoading(false));
  }, []);

  return (
    <div style={{ maxWidth: 1100, margin: "0 auto", padding: "32px 24px 64px", fontFamily: "var(--font-geist-sans)" }}>
      <NavBar active="prompts" />

      <div style={{ marginBottom: 16 }}>
        <Title level={3} style={{ margin: 0, fontSize: 22, color: "#0f172a" }}>
          Prompt inspector
        </Title>
        <Text type="secondary" style={{ fontSize: 13 }}>
          See exactly what the LLM is told. Each pipeline (extract + validate) has
          a global base prompt; path-specific addendums are appended on top for
          combinations that need extra rules.
        </Text>
      </div>

      {loading && (
        <div style={{ display: "flex", justifyContent: "center", padding: 40 }}>
          <Spin />
        </div>
      )}

      {!loading && data && (
        <Tabs
          items={[
            {
              key: "extract",
              label: <span><b>Extract</b> · {data.extract.paths.length} path addendums</span>,
              children: <StageView stage={data.extract} />,
            },
            {
              key: "validate",
              label: <span><b>Validate</b> · {data.validate.paths.length} path addendums</span>,
              children: <StageView stage={data.validate} />,
            },
          ]}
        />
      )}
    </div>
  );
}
