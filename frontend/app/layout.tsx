import type { Metadata } from "next";
import Link from "next/link";
import { Geist, Geist_Mono } from "next/font/google";
import "./globals.css";
import "../src/header.css";
import StagingBanner from "../src/components/StagingBanner";
import SlackHelpButton from "../src/components/SlackHelpButton";

const geistSans = Geist({
  variable: "--font-geist-sans",
  subsets: ["latin"],
});

const geistMono = Geist_Mono({
  variable: "--font-geist-mono",
  subsets: ["latin"],
});

export const metadata: Metadata = {
  title: "Content Catalogue - Marketplace Innovate",
  description: "Content catalogue",
  icons: { icon: "/catalogue/mi-logo.svg" },
};

export default function RootLayout({
  children,
}: Readonly<{
  children: React.ReactNode;
}>) {
  return (
    <html lang="en">
      <body
        className={`${geistSans.variable} ${geistMono.variable} antialiased`}
      >
        <div style={{ minHeight: "100vh", background: "#ffffff" }}>
          <div style={{ padding: 0, background: "#ffffff" }}>
            <div className="header">
              <div className="header-background" />
              <div className="header-bar">
                <div className="header-content">
                  <img alt="Marketplace Innovate Logo" loading="lazy" width="32" height="32" decoding="async" className="header-logo" style={{ color: "transparent" }} src="/catalogue/mi-logo.svg" />
                  <div className="header-title"><span>Marketplace</span><span>Innovate</span></div>
                </div>
                <nav className="header-nav" aria-label="Main">
                  <Link href="/content/utils" className="header-nav-cta">
                    Content tools
                  </Link>
                </nav>
              </div>
            </div>
          </div>
          <StagingBanner />
          <main style={{ background: "transparent" }}>
            {children}
          </main>
          <SlackHelpButton />
        </div>
      </body>
    </html>
  );
}
