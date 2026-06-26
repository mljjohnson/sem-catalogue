import { redirect } from "next/navigation";

/** @deprecated use `/content-v1/utils/nofollow-issues` */
export default function LegacyNofollowIssuesRedirect() {
  redirect("/content-v1/utils/nofollow-issues");
}
