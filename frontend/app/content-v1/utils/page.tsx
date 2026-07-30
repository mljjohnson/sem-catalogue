import { redirect } from "next/navigation";

/** @deprecated use `/content/utils` */
export default function LegacyContentUtilsRedirect() {
  redirect("/content/utils");
}
