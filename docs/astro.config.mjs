import starlight from '@astrojs/starlight';
import { defineConfig } from 'astro/config';

export default defineConfig({
  site: 'https://brian14708.github.io',
  base: '/zstar/',
  redirects: { '/reference/spec': '/zstar/reference/spec/core/' },
  integrations: [
    starlight({
      title: 'Zstar',
      logo: { src: './public/logo.svg', alt: '' },
      description: 'An indexed tar.zst format for reading files and byte ranges.',
      customCss: ['./src/styles/typography.css', './src/styles/theme.css'],
      social: [{ icon: 'github', label: 'GitHub', href: 'https://github.com/brian14708/zstar' }],
      expressiveCode: {
        defaultProps: { wrap: true },
        shiki: { langAlias: { cddl: 'text' } },
      },
      sidebar: [
        { label: 'Overview', link: '/' },
        { label: 'Format specification', link: '/reference/spec/core/' },
        {
          label: 'SDKs',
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
