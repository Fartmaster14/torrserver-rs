import { defineConfig } from 'vite';
import preact from '@preact/preset-vite';
import tailwindcss from '@tailwindcss/vite';

export default defineConfig({
  plugins: [preact(), tailwindcss()],
  server: {
    port: 5173,
    proxy: {
      '/echo': 'http://127.0.0.1:8090',
      '/shutdown': 'http://127.0.0.1:8090',
      '/settings': 'http://127.0.0.1:8090',
      '/torrents': 'http://127.0.0.1:8090',
      '/torrent': 'http://127.0.0.1:8090',
      '/cache': 'http://127.0.0.1:8090',
      '/viewed': 'http://127.0.0.1:8090',
      '/stream': 'http://127.0.0.1:8090',
      '/play': 'http://127.0.0.1:8090',
      '/playlist': 'http://127.0.0.1:8090',
      '/playlistall': 'http://127.0.0.1:8090',
      '/subs': 'http://127.0.0.1:8090',
      '/mediabase': 'http://127.0.0.1:8090',
      '/tmdb': 'http://127.0.0.1:8090',
      '/download': 'http://127.0.0.1:8090',
      '/stat': 'http://127.0.0.1:8090',
      '/magnets': 'http://127.0.0.1:8090'
    }
  },
  build: {
    outDir: 'dist',
    emptyOutDir: true,
    minify: 'esbuild',
    target: 'es2020'
  }
});
