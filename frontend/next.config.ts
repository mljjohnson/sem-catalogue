import type { NextConfig } from "next";

const nextConfig: NextConfig = {
  eslint: { ignoreDuringBuilds: true },
  typescript: { ignoreBuildErrors: true },
  basePath: "/catalogue",
  async redirects() {
    return [
      // Legacy /sem-catalogue URLs → new location
      // Note: only effective if the reverse proxy forwards /sem-catalogue/* to this app.
      // If not, add a matching rule at the ALB/nginx level pointing to /catalogue/sem.
      { source: "/sem-catalogue", destination: "/catalogue/sem", permanent: true },
      { source: "/sem-catalogue/:path*", destination: "/catalogue/sem/:path*", permanent: true },
      // content-beta was renamed to content (it's the primary surface now, not a beta).
      // Keep old bookmarks working. basePath (/catalogue) is applied automatically,
      // so these match /catalogue/content-beta/* → /catalogue/content/*.
      { source: "/content-beta", destination: "/content", permanent: true },
      { source: "/content-beta/:path*", destination: "/content/:path*", permanent: true },
      // Content tools hub moved off content-v1 branding.
      { source: "/content-v1/utils", destination: "/content/utils", permanent: true },
      { source: "/content-v1/utils/:path*", destination: "/content/utils/:path*", permanent: true },
    ];
  },
};

export default nextConfig;
