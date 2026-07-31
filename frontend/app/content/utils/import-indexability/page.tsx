import { redirect } from "next/navigation";

/** @deprecated use `/admin` (Import Google indexability card). */
export default function ImportIndexabilityRedirect() {
  redirect("/admin#import-indexability");
}
