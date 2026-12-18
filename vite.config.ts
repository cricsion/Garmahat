import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';

export default defineConfig({
  root: 'web',
  plugins: [react()],
  build: { outDir: '../frontend-dist', emptyOutDir: true },
  server: {
    port: 5173,
    proxy: { '/v1': 'http://localhost:3001' },
  },
});
