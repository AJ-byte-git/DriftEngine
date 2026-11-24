import type { Config } from 'tailwindcss'

export default {
  content: ['./index.html', './src/**/*.{ts,tsx}'],
  theme: {
    extend: {
      fontSize: {
        // Bump every tier up one notch globally
        xs:   ['0.8rem',  { lineHeight: '1.25rem' }],   // was 0.75rem
        sm:   ['0.925rem',{ lineHeight: '1.5rem'  }],   // was 0.875rem
        base: ['1.0rem',  { lineHeight: '1.6rem'  }],
      },
      fontFamily: {
        mono: ['JetBrains Mono', 'Fira Code', 'Consolas', 'monospace'],
      },
      colors: {
        // Richer surface colours — slightly lighter than pure gray-9x0
        surface: {
          DEFAULT: '#141720',   // page bg  (was gray-950 = #030712)
          card:    '#1a1f2e',   // card bg  (was gray-900 = #111827)
          raised:  '#222840',   // hover/active surface
        },
        // Design tokens — values live in src/index.css (:root --c-*)
        canvas: {
          base:     'var(--c-bg-base)',
          surface:  'var(--c-bg-surface)',
          elevated: 'var(--c-bg-elevated)',
          node:     'var(--c-bg-node-idle)',
        },
        edge: {
          payload:       'var(--c-edge-payload)',
          queue:         'var(--c-edge-queue)',
          ddl:           'var(--c-edge-ddl)',
          semantic:      'var(--c-edge-semantic)',
          storage:       'var(--c-edge-storage)',
          error:         'var(--c-edge-error)',
          observability: 'var(--c-edge-observability)',
        },
      },
    },
  },
  plugins: [],
} satisfies Config
