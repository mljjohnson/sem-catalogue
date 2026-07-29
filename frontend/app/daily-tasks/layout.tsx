"use client";

import RequireAdmin from "@/src/components/RequireAdmin";

export default function DailyTasksLayout({ children }: { children: React.ReactNode }) {
  return <RequireAdmin>{children}</RequireAdmin>;
}
