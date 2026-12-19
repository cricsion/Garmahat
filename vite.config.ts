import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';

// Production-only CSP: GitHub/S3 builds get it, the Vite dev server (which
// injects inline scripts) keeps working.
function cspPlugin(apiUrl?: string) {
  const api = apiUrl ? new URL(apiUrl).origin : '';
  const policy = [
    "default-src 'self'",
    "script-src 'self'",
    "style-src 'self' 'unsafe-inline'",
    `connect-src 'self'${api ? ' ' + api : ''} https://cognito-idp.ap-southeast-2.amazonaws.com`,
    "img-src 'self' data:",
    "base-uri 'none'",
  ].join('; ');
  return {
    name: 'inject-csp', apply: 'build' as const,
    transformIndexHtml(html: string) {
      return html.replace('<head>', `<head>\n    <meta http-equiv="Content-Security-Policy" content="${policy}" />`);
    },
  };
}

export default defineConfig({
  root: 'web',
  plugins: [react(), cspPlugin(process.env.VITE_API_URL)],
  build: { outDir: '../frontend-dist', emptyOutDir: true },
  server: {
    port: 5173,
    proxy: { '/v1': 'http://localhost:3001' },
  },
});
