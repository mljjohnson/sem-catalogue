"use client";

import "@ant-design/v5-patch-for-react-19";
import React from "react";
import {
  Alert,
  Button,
  Card,
  ConfigProvider,
  Form,
  Input,
  Popconfirm,
  Space,
  Table,
  Tag,
  Typography,
  message,
} from "antd";
import type { ColumnsType } from "antd/es/table";
import { PlusOutlined, ReloadOutlined, UserOutlined } from "@ant-design/icons";
import axios from "axios";
import RequireAdmin from "@/src/components/RequireAdmin";
import { getApiBase } from "@/src/lib/api";

const { Title, Text, Paragraph } = Typography;

type AdminUser = {
  id: number;
  email: string;
  name: string | null;
  is_active: boolean;
  created_at: string | null;
  updated_at: string | null;
};

type Me = {
  email?: string | null;
  is_admin?: boolean;
};

function authHeaders(): Record<string, string> {
  const token =
    typeof window !== "undefined" ? localStorage.getItem("auth_token") || "" : "";
  const headers: Record<string, string> = {};
  if (token) headers.Authorization = token;
  return headers;
}

function AdminUsersPageInner() {
  const [users, setUsers] = React.useState<AdminUser[]>([]);
  const [meEmail, setMeEmail] = React.useState<string | null>(null);
  const [loading, setLoading] = React.useState(true);
  const [saving, setSaving] = React.useState(false);
  const [error, setError] = React.useState<string | null>(null);
  const [form] = Form.useForm<{ email: string; name?: string }>();

  const load = React.useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const [usersRes, meRes] = await Promise.all([
        axios.get<{ users: AdminUser[] }>(`${getApiBase()}/admin/users`, {
          headers: authHeaders(),
          withCredentials: true,
        }),
        axios.get<Me>(`${getApiBase()}/admin/me`, {
          headers: authHeaders(),
          withCredentials: true,
        }),
      ]);
      setUsers(usersRes.data.users || []);
      setMeEmail((meRes.data.email || "").trim().toLowerCase() || null);
    } catch (e: unknown) {
      const msg = axios.isAxiosError(e)
        ? (e.response?.data as { error?: string })?.error || e.message
        : "Failed to load admins";
      setError(msg);
    } finally {
      setLoading(false);
    }
  }, []);

  React.useEffect(() => {
    load();
  }, [load]);

  const onAdd = async (values: { email: string; name?: string }) => {
    setSaving(true);
    try {
      const res = await axios.post(
        `${getApiBase()}/admin/users`,
        {
          email: values.email.trim().toLowerCase(),
          name: values.name?.trim() || null,
          is_active: true,
        },
        { headers: authHeaders(), withCredentials: true }
      );
      message.success(
        res.data?.created
          ? `Added ${values.email.trim().toLowerCase()}`
          : `Updated ${values.email.trim().toLowerCase()} (reactivated if inactive)`
      );
      form.resetFields();
      await load();
    } catch (e: unknown) {
      const msg = axios.isAxiosError(e)
        ? (e.response?.data as { error?: string })?.error || e.message
        : "Failed to add admin";
      message.error(msg);
    } finally {
      setSaving(false);
    }
  };

  const setActive = async (user: AdminUser, is_active: boolean) => {
    try {
      await axios.patch(
        `${getApiBase()}/admin/users/${user.id}`,
        { is_active },
        { headers: authHeaders(), withCredentials: true }
      );
      message.success(
        is_active
          ? `Restored admin access for ${user.email}`
          : `Removed admin access for ${user.email}`
      );
      await load();
    } catch (e: unknown) {
      const msg = axios.isAxiosError(e)
        ? (e.response?.data as { error?: string })?.error || e.message
        : "Failed to update admin";
      message.error(msg);
    }
  };

  const columns: ColumnsType<AdminUser> = [
    {
      title: "Email",
      dataIndex: "email",
      key: "email",
      render: (email: string) => (
        <Space>
          <Text code>{email}</Text>
          {meEmail && email.toLowerCase() === meEmail ? (
            <Tag color="blue">you</Tag>
          ) : null}
        </Space>
      ),
    },
    {
      title: "Name",
      dataIndex: "name",
      key: "name",
      render: (name: string | null) => name || <Text type="secondary">—</Text>,
    },
    {
      title: "Status",
      dataIndex: "is_active",
      key: "is_active",
      width: 120,
      render: (active: boolean) =>
        active ? <Tag color="success">Active</Tag> : <Tag>Excluded</Tag>,
    },
    {
      title: "Updated",
      dataIndex: "updated_at",
      key: "updated_at",
      width: 180,
      render: (v: string | null) =>
        v ? new Date(v).toLocaleString() : <Text type="secondary">—</Text>,
    },
    {
      title: "Actions",
      key: "actions",
      width: 160,
      render: (_, row) => {
        const isSelf = meEmail && row.email.toLowerCase() === meEmail;
        if (row.is_active) {
          return (
            <Popconfirm
              title="Remove admin access?"
              description={
                isSelf
                  ? "This is your own account — you will lose the settings menu after refresh."
                  : `${row.email} will no longer see admin tools.`
              }
              okText="Exclude"
              okButtonProps={{ danger: true }}
              onConfirm={() => setActive(row, false)}
            >
              <Button size="small" danger disabled={Boolean(isSelf)}>
                Exclude
              </Button>
            </Popconfirm>
          );
        }
        return (
          <Button size="small" type="primary" ghost onClick={() => setActive(row, true)}>
            Restore
          </Button>
        );
      },
    },
  ];

  const activeCount = users.filter((u) => u.is_active).length;

  return (
    <ConfigProvider theme={{ token: { colorPrimary: "#ea580c", borderRadius: 10 } }}>
      <div style={{ maxWidth: 960, margin: "0 auto", padding: "28px 24px 48px" }}>
        <Space align="start" style={{ justifyContent: "space-between", width: "100%", marginBottom: 8 }}>
          <div>
            <Title level={3} style={{ margin: 0 }}>
              <UserOutlined style={{ marginRight: 8 }} />
              Admins
            </Title>
            <Paragraph type="secondary" style={{ marginTop: 8, marginBottom: 0 }}>
              Who can open admin settings (workspace, daily tasks, page views, script runner, etc.).
              Exclude sets <Text code>is_active=false</Text> — the row stays for audit; Restore brings them back.
            </Paragraph>
          </div>
          <Button icon={<ReloadOutlined />} onClick={load} loading={loading}>
            Refresh
          </Button>
        </Space>

        {error ? (
          <Alert type="error" showIcon message={error} style={{ marginBottom: 16 }} />
        ) : null}

        <Card title="Add admin" style={{ marginBottom: 16 }}>
          <Form form={form} layout="inline" onFinish={onAdd} style={{ flexWrap: "wrap", gap: 8 }}>
            <Form.Item
              name="email"
              rules={[
                { required: true, message: "Email required" },
                { type: "email", message: "Enter a valid email" },
              ]}
              style={{ minWidth: 260, flex: 1 }}
            >
              <Input placeholder="name@forbes.com" allowClear />
            </Form.Item>
            <Form.Item name="name" style={{ minWidth: 160 }}>
              <Input placeholder="Display name (optional)" allowClear />
            </Form.Item>
            <Form.Item>
              <Button type="primary" htmlType="submit" icon={<PlusOutlined />} loading={saving}>
                Add
              </Button>
            </Form.Item>
          </Form>
        </Card>

        <Card
          title={
            <Space>
              <span>Admin list</span>
              <Tag>{activeCount} active</Tag>
              {users.length !== activeCount ? (
                <Tag>{users.length - activeCount} excluded</Tag>
              ) : null}
            </Space>
          }
        >
          <Table
            rowKey="id"
            loading={loading}
            columns={columns}
            dataSource={users}
            pagination={false}
            size="middle"
          />
        </Card>
      </div>
    </ConfigProvider>
  );
}

export default function AdminUsersPage() {
  return (
    <RequireAdmin>
      <AdminUsersPageInner />
    </RequireAdmin>
  );
}
