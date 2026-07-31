"use client";

import React from "react";
import Link from "next/link";
import { Button, Dropdown } from "antd";
import type { MenuProps } from "antd";
import { SettingOutlined, ExperimentOutlined, AppstoreOutlined, TeamOutlined, ToolOutlined, CloudUploadOutlined } from "@ant-design/icons";
import { getApiBase } from "@/src/lib/api";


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

    fetch(`${getApiBase()}/admin/me`, {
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

  // Consumer-facing entry: the catalogued-content table.
  const commonItems: MenuProps["items"] = [
    {
      key: "catalogue",
      label: <Link href="/content">Catalogued content</Link>,
      icon: <AppstoreOutlined />,
    },
    {
      key: "content-tools",
      label: <Link href="/content/utils">Content tools</Link>,
      icon: <ToolOutlined />,
    },
  ];

  // Admin-only tooling. Vision/Web-search extraction experiments and
  // Self-improvement are intentionally omitted from the nav.
  const adminItems: MenuProps["items"] = isAdmin
    ? [
        { type: "divider" as const },
        {
          key: "admins",
          label: <Link href="/admin/users">Admins</Link>,
          icon: <TeamOutlined />,
        },
        {
          key: "import-indexability",
          label: <Link href="/admin/import-indexability">Import Google indexability</Link>,
          icon: <CloudUploadOutlined />,
        },
        {
          key: "workspace",
          label: <Link href="/content/workspace-det">Cataloguing workspace</Link>,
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
        {
          key: "scripts",
          label: <Link href="/admin/scripts">Script runner</Link>,
          icon: <ExperimentOutlined />,
        },
        {
          key: "migration",
          label: <Link href="/admin/migration">DB migration</Link>,
          icon: <ExperimentOutlined />,
        },
      ]
    : [];

  return (
    <nav className="header-nav" aria-label="Main" style={{ display: "inline-flex", alignItems: "center", gap: 8 }}>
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
