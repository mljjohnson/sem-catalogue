import type { Metadata } from "next";
import ContentChrome from "./ContentChrome";

// Route-scoped metadata: the /content subtree gets the blue favicon variant,
// overriding the orange one set in the root layout.
export const metadata: Metadata = {
  icons: { icon: "/catalogue/mi-logo-blue.svg" },
};

export default function ContentLayout({
  children,
}: Readonly<{ children: React.ReactNode }>) {
  return (
    <>
      <ContentChrome />
      {children}
    </>
  );
}
