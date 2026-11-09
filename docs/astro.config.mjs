import starlight from '@astrojs/starlight';
import { defineConfig } from 'astro/config';

export default defineConfig({
  site: 'https://brian14708.github.io',
  base: '/zstar/',
  integrations: [
    starlight({
      title: 'Zstar',
      logo: { src: './public/logo.svg', alt: '' },
      description: 'A core specification for indexed tar.zst archives, with optional extensions.',
      customCss: ['./src/styles/typography.css', './src/styles/theme.css'],
      social: [{ icon: 'github', label: 'GitHub', href: 'https://github.com/brian14708/zstar' }],
      expressiveCode: { shiki: { langAlias: { cddl: 'text', abnf: 'text' } } },
      sidebar: [
        { label: 'Overview', link: '/' },
        {
          label: 'Draft specifications',
          items: [
            { label: 'Overview', link: '/reference/spec/' },
            { label: 'Core format', link: '/reference/spec/core/' },
            { label: 'External content', link: '/reference/spec/external-content/' },
            { label: 'Catalog proposal', link: '/reference/spec/catalog/' },
          ],
        },
        {
          label: 'SDK scaffolds',
          items: [
            { label: 'Rust', link: '/sdks/rust/' },
            { label: 'Python', link: '/sdks/python/' },
            { label: 'Go', link: '/sdks/go/' },
          ],
        },
      ],
    }),
  ],
});
