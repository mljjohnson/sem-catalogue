"use client";

import "@ant-design/v5-patch-for-react-19";
import React from "react";
import Link from "next/link";
import { ConfigProvider, App, Space, Tag } from "antd";
import { ThunderboltOutlined } from "@ant-design/icons";
import RequireAdmin from "@/src/components/RequireAdmin";
import DeterministicProgressBanner from "./progressBanner";

// Parallel to the LLM cataloguing workspace, but hardwired to the deterministic
// (no-model) engine. Same section-by-section driving surface; every catalogue
// action runs the heuristic extractor and every section rollup is scoped to
// engine=deterministic runs only.
export default function DeterministicWorkspaceLayout({ children }: { children: React.ReactNode }) {
  return (
    <RequireAdmin>
      <ConfigProvider
        theme={{
          token: {
            colorPrimary: "#7c3aed",
            borderRadius: 10,
            fontFamily: "var(--font-geist-sans)",
            colorBgContainer: "#ffffff",
          },
        }}
      >
        <App component={false}>
        <div style={{ minHeight: "100vh", background: "#f7f8fb" }}>
          <header
            style={{
              position: "sticky",
              top: 0,
              zIndex: 10,
              background: "rgba(255,255,255,0.85)",
              backdropFilter: "blur(8px)",
              borderBottom: "1px solid #e8ebf2",
            }}
          >
            <div
              style={{
                maxWidth: 1280,
                margin: "0 auto",
                padding: "14px 24px",
                display: "flex",
                alignItems: "center",
                justifyContent: "space-between",
              }}
            >
              <Link
                href="/content/workspace-det"
                style={{ display: "flex", alignItems: "center", gap: 10, textDecoration: "none" }}
              >
                <span
                  style={{
                    width: 26,
                    height: 26,
                    borderRadius: 8,
                    background: "linear-gradient(135deg, #7c3aed, #c4b5fd)",
                    display: "inline-flex",
                    alignItems: "center",
                    justifyContent: "center",
                  }}
                >
                  <ThunderboltOutlined style={{ color: "#fff", fontSize: 14 }} />
                </span>
                <span style={{ fontSize: 15, fontWeight: 700, color: "#1e1b4b" }}>
                  Deterministic Workspace
                </span>
                <Tag color="purple" style={{ marginInlineStart: 4 }}>no-LLM</Tag>
              </Link>
              <Space size={18}>
                <Link
                  href="/content/workspace-det/capabilities"
                  style={{ fontSize: 13, fontWeight: 600, color: "#7c3aed", textDecoration: "none" }}
                >
                  Capability map
                </Link>
                <Link
                  href="/content/workspace-det/components"
                  style={{ fontSize: 13, fontWeight: 600, color: "#7c3aed", textDecoration: "none" }}
                >
                  Components
                </Link>
                <Link
                  href="/content/workspace-det/issues"
                  style={{ fontSize: 13, fontWeight: 600, color: "#dc2626", textDecoration: "none" }}
                >
                  Issue bucket
                </Link>
                <Link
                  href="/content/workspace-det/recheck"
                  style={{ fontSize: 13, fontWeight: 600, color: "#0f766e", textDecoration: "none" }}
                >
                  Re-check approved
                </Link>
                <Link
                  href="/content/workspace"
                  style={{ fontSize: 13, fontWeight: 600, color: "#4338ca", textDecoration: "none" }}
                >
                  LLM workspace
                </Link>
                <Link
                  href="/content/workspace/inventory"
                  style={{ fontSize: 13, fontWeight: 600, color: "#7c3aed", textDecoration: "none" }}
                >
                  URL inventory
                </Link>
                <Link
                  href="/content"
                  style={{ fontSize: 12, color: "#94a3b8", textDecoration: "none" }}
                >
                  ← back to beta tools
                </Link>
              </Space>
            </div>
            <DeterministicProgressBanner />
          </header>
          <main style={{ maxWidth: 1280, margin: "0 auto", padding: "28px 24px 72px" }}>
            {children}
          </main>
        </div>
        </App>
      </ConfigProvider>
    </RequireAdmin>
  );
}
