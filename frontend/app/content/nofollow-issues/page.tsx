import { redirect } from "next/navigation";

/** @deprecated use `/content/utils/nofollow-issues` */
export default function LegacyNofollowIssuesRedirect() {
  redirect("/content/utils/nofollow-issues");
}
