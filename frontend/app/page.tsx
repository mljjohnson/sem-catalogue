import Link from "next/link";

export default function RootPage() {
  return (
    <div style={{ padding: "64px 24px", maxWidth: 1000, margin: "0 auto", textAlign: "center" }}>
      <h1 style={{ marginBottom: 8, fontSize: 32, fontWeight: 700 }}>Catalogue</h1>
      <p style={{ marginBottom: 24, color: "#6b7280" }}>Choose a dashboard.</p>
      <div style={{ display: "inline-flex", gap: 12 }}>
        <Link href="/sem">
          <span style={{ background: "#ff512f", color: "white", borderRadius: 6, padding: "8px 14px", display: "inline-block" }}>
            SEM Catalogue
          </span>
        </Link>
        <Link href="/content">
          <span style={{ border: "1px solid #d1d5db", borderRadius: 6, padding: "8px 14px", display: "inline-block" }}>
            Content Catalogue
          </span>
        </Link>
      </div>
    </div>
  );
}
