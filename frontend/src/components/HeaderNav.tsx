"use client";

import React from "react";
import Link from "next/link";
import { Button, Dropdown } from "antd";
import type { MenuProps } from "antd";
import { SettingOutlined, ExperimentOutlined } from "@ant-design/icons";
import WhatsNewButton from "./WhatsNew";

const API_BASE = process.env.NEXT_PUBLIC_API_URL || "http://localhost:8000/sem-api";

type AdminMeResponse = {
  authorized?: boolean;
  is_admin?: boolean;
};

export default function HeaderNav() {
  const [isAdmin, setIsAdmin] = React.useState(false);

  React.useEffect(() => {
    let mounted = true;
    const token = typeof window !== "undefined" ? localStorage.getItem("auth_token") || "" : "";
    const headers: Record<string, string> = {};
    if (token) headers.Authorization = token;

    fetch(`${API_BASE}/admin/me`, {
      method: "GET",
      headers,
      credentials: "include",
    })
      .then(async (r) => {
        if (!r.ok) return null;
        return (await r.json()) as AdminMeResponse;
      })
      .then((data) => {
        if (!mounted) return;
        setIsAdmin(Boolean(data?.is_admin));
      })
      .catch(() => {
        if (!mounted) return;
        setIsAdmin(false);
      });

    return () => {
      mounted = false;
    };
  }, []);

  const commonItems: MenuProps["items"] = [
    {
      key: "content-tools",
      label: <Link href="/content/utils">Content tools</Link>,
      icon: <SettingOutlined />,
    },
  ];

  const adminItems: MenuProps["items"] = isAdmin
    ? [
        { type: "divider" as const },
        {
          key: "content-beta",
          label: <Link href="/content-beta">Content beta</Link>,
          icon: <ExperimentOutlined />,
        },
        {
          key: "daily-tasks",
          label: <Link href="/daily-tasks">Daily tasks</Link>,
          icon: <SettingOutlined />,
        },
        {
          key: "page-views",
          label: <Link href="/page-views">Page views</Link>,
          icon: <SettingOutlined />,
        },
        {
          key: "admin",
          label: <Link href="/admin">Admin</Link>,
          icon: <SettingOutlined />,
        },
      ]
    : [];

  return (
    <nav className="header-nav" aria-label="Main" style={{ display: "inline-flex", alignItems: "center", gap: 8 }}>
      <WhatsNewButton />
      <Dropdown
        menu={{ items: [...commonItems, ...adminItems] }}
        trigger={["click"]}
        placement="bottomRight"
      >
        <Button
          className="header-nav-icon-btn"
          type="primary"
          icon={<SettingOutlined />}
          aria-label="Open tools menu"
        />
      </Dropdown>
    </nav>
  );
}
