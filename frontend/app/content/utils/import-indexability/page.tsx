import { redirect } from "next/navigation";

/** @deprecated use `/admin/import-indexability` */
export default function ImportIndexabilityRedirect() {
  redirect("/admin/import-indexability");
}
