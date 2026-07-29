"use client";

import React from "react";
import { Alert, Result, Spin } from "antd";
import { getApiBase } from "@/src/lib/api";

type AdminMeResponse = {
  authorized?: boolean;
  is_admin?: boolean;
  email?: string | null;
};

/**
 * Client-side gate for admin-only pages. Hiding links in HeaderNav is not
 * enough — anyone can deep-link. Blocks render until /admin/me says is_admin.
 */
export default function RequireAdmin({ children }: { children: React.ReactNode }) {
  const [state, setState] = React.useState<"loading" | "ok" | "denied">("loading");
  const [email, setEmail] = React.useState<string | null>(null);

  React.useEffect(() => {
    let mounted = true;
    const token =
      typeof window !== "undefined" ? localStorage.getItem("auth_token") || "" : "";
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
        setEmail((data?.email || "").trim() || null);
        setState(data?.is_admin ? "ok" : "denied");
      })
      .catch(() => {
        if (!mounted) return;
        setState("denied");
      });

    return () => {
      mounted = false;
    };
  }, []);

  if (state === "loading") {
    return (
      <div
        style={{
          minHeight: "40vh",
          display: "flex",
          alignItems: "center",
          justifyContent: "center",
        }}
      >
        <Spin size="large" tip="Checking access…" />
      </div>
    );
  }

  if (state === "denied") {
    return (
      <div style={{ maxWidth: 560, margin: "48px auto", padding: "0 16px" }}>
        <Result
          status="403"
          title="Admin access required"
          subTitle={
            email
              ? `${email} is not on the admin list. Ask an existing admin to add you.`
              : "Sign in with SSO, then ask an existing admin to add your email."
          }
        />
        <Alert
          type="info"
          showIcon
          message="Admins are managed at Settings → Admins (/catalogue/admin/users), or via POST /sem-api/admin/users."
        />
      </div>
    );
  }

  return <>{children}</>;
}
