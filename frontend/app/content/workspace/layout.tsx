"use client";

import "@ant-design/v5-patch-for-react-19";
import React from "react";
import Link from "next/link";
import { ConfigProvider, App, Space } from "antd";

// A deliberately clean, self-contained shell — NOT the old content NavBar.
// The workspace is the single surface for driving cataloguing section-by-section.
export default function WorkspaceLayout({ children }: { children: React.ReactNode }) {
  return (
    <ConfigProvider
      theme={{
        token: {
          colorPrimary: "#4338ca",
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
              href="/content/workspace"
              style={{ display: "flex", alignItems: "center", gap: 10, textDecoration: "none" }}
            >
              <span
                style={{
                  width: 26,
                  height: 26,
                  borderRadius: 8,
                  background: "linear-gradient(135deg, #EA7F67, #F9B5A9)",
                  display: "inline-block",
                }}
              />
              <span style={{ fontSize: 15, fontWeight: 700, color: "#1e1b4b" }}>
                Cataloguing Workspace
              </span>
            </Link>
            <Space size={18}>
              <Link
                href="/content/workspace/inventory"
                style={{ fontSize: 13, fontWeight: 600, color: "#4338ca", textDecoration: "none" }}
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
        </header>
        <main style={{ maxWidth: 1280, margin: "0 auto", padding: "28px 24px 72px" }}>
          {children}
        </main>
      </div>
      </App>
    </ConfigProvider>
  );
}
