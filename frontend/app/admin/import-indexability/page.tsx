import { redirect } from "next/navigation";

/** @deprecated UI lives on `/admin` (Import Google indexability card). */
export default function ImportIndexabilityRedirect() {
  redirect("/admin#import-indexability");
}
