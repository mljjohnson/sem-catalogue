"use client";

import RequireAdmin from "@/src/components/RequireAdmin";

export default function PageViewsLayout({ children }: { children: React.ReactNode }) {
  return <RequireAdmin>{children}</RequireAdmin>;
}
