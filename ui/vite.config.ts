// ui/vite.config.ts
// Dev server proxies /v1 and /ws to the api-gateway (VITE_API_PROXY_TARGET),
// so the app always talks to its own origin, as it does behind nginx.
import tailwindcss from '@tailwindcss/vite';
import react from '@vitejs/plugin-react';
import { defineConfig, loadEnv } from 'vite';

export default defineConfig(({ mode }) => {
  const env = loadEnv(mode, process.cwd(), 'VITE_');
  const target = env.VITE_API_PROXY_TARGET;
  return {
    plugins: [react(), tailwindcss()],
    server: target
      ? {
          proxy: {
            '/v1': { target, changeOrigin: false },
            '/ws': { target, ws: true, changeOrigin: false },
          },
        }
      : undefined,
    build: { sourcemap: true, target: 'es2022' },
    test: {
      environment: 'jsdom',
      globals: true,
      setupFiles: ['./src/test/setup.ts'],
      css: false,
    },
  };
});
