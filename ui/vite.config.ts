import {defineConfig} from 'vite';
import react from '@vitejs/plugin-react';

export default defineConfig(({mode}) => {
  const moduleName = mode === 'cache-action' ? 'cache-action' : 'index';
  return {
    plugins: [react()],
    build: {
      emptyOutDir: moduleName === 'index',
      lib: {
        entry: `src/${moduleName}.tsx`, formats: ['iife'],
        name: '__tabularis_plugin__', fileName: () => `${moduleName}.js`,
      },
      rollupOptions: {
        external: ['react', 'react/jsx-runtime', '@tabularis/plugin-api'],
        output: {globals: {react: 'React', 'react/jsx-runtime': 'ReactJSXRuntime', '@tabularis/plugin-api': '__TABULARIS_API__'}},
      },
    }
  };
});
