import starlight from '@astrojs/starlight';
import { defineConfig } from 'astro/config';
import { sdks } from './src/sdks.mjs';

export default defineConfig({
  site: 'https://brian14708.github.io',
  base: '/zstar/',
  redirects: { '/reference/spec': '/zstar/reference/spec/core/' },
  integrations: [
    starlight({
      title: 'Zstar',
      disable404Route: true,
      logo: { src: './public/logo.svg', alt: '' },
      description: 'An indexed tar.zst format for reading files and byte ranges.',
      customCss: ['./src/styles/theme.css', './src/styles/typography.css'],
      components: {
        Header: './src/components/Header.astro',
        Hero: './src/components/Hero.astro',
        Footer: './src/components/Footer.astro',
        PageTitle: './src/components/PageTitle.astro',
        TwoColumnContent: './src/components/TwoColumnContent.astro',
      },
      social: [{ icon: 'github', label: 'GitHub', href: 'https://github.com/brian14708/zstar' }],
      expressiveCode: {
        defaultProps: {
          wrap: true,
          overridesByLang: {
            sh: { frame: 'none' },
            rust: { title: 'Rust' },
            python: { title: 'Python' },
            go: { title: 'Go' },
            cddl: { title: 'CDDL' },
          },
        },
        styleOverrides: {
          borderRadius: '0.625rem',
          borderColor: 'var(--sl-color-hairline)',
          codePaddingBlock: '1rem',
          codePaddingInline: '1.25rem',
          codeLineHeight: '1.65',
          frames: {
            editorActiveTabIndicatorHeight: '0',
            inlineButtonBackground: 'transparent',
            inlineButtonBorderOpacity: '0',
          },
        },
        shiki: { langAlias: { cddl: 'text' } },
      },
      sidebar: [
        { label: 'Overview', link: '/' },
        { label: 'Guide', items: ['quickstart', 'external-sources'] },
        { label: 'SDK', items: sdks.map(({ slug }) => slug) },
        { label: 'Format spec', slug: 'reference/spec/core' },
      ],
    }),
  ],
});
