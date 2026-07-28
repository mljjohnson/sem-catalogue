// The highlight view moved under /content (it's part of the consumer-facing
// content surface now; /mentions itself is internal tooling). This stub keeps
// old bookmarks/links working.

import { redirect } from "next/navigation";

export default async function LegacyHighlightRedirect({
  params,
}: {
  params: Promise<{ run_id: string }>;
}) {
  const { run_id } = await params;
  redirect(`/content/mentions/highlight/${run_id}`);
}
