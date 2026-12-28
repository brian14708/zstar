import { mkdir, readFile, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { sdks } from '../src/sdks.mjs';

const docsRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const repositoryRoot = path.resolve(docsRoot, '..');
const repositoryPrefix = 'https://github.com/brian14708/zstar/blob/main/';
const contentRoot = path.join(docsRoot, 'src/content/docs');
const pages = [
  {
    source: 'spec/draft.md',
    slug: 'reference/spec/core',
    title: 'Zstar format specification',
    description: 'Wire format, manifest schema and validation rules for indexed tar.zst archives.',
  },
  ...sdks,
];

for (const { source, slug, title, description } of pages) {
  const destination = path.join(contentRoot, `${slug}.md`);
  let content = await readFile(path.join(repositoryRoot, source), 'utf8');
  // Keep the published title in frontmatter while preserving existing anchors.
  content = content.replace(/^# .+(?:\r?\n)+/, '');
  // README links point to repository sources; published links point to routes.
  content = content.replace(/\]\(([^)]+)\)/g, (match, target) => {
    const localTarget = target.startsWith(repositoryPrefix)
      ? target.slice(repositoryPrefix.length)
      : target;
    if (/^(?:[a-z]+:|\/|#)/i.test(localTarget)) return match;
    const [file, fragment] = localTarget.split('#');
    const resolved = target.startsWith(repositoryPrefix)
      ? path.resolve(repositoryRoot, file)
      : path.resolve(path.dirname(path.join(repositoryRoot, source)), file);
    const generated = pages.find(page => path.resolve(repositoryRoot, page.source) === resolved);
    if (generated) return `](/zstar/${generated.slug}/${fragment ? `#${fragment}` : ''})`;
    const relative = path.relative(contentRoot, resolved);
    if (relative.startsWith('..') || !/\.mdx?$/.test(relative)) {
      const repositoryPath = path.relative(repositoryRoot, resolved).split(path.sep).join('/');
      return `](${repositoryPrefix}${repositoryPath}${fragment ? `#${fragment}` : ''})`;
    }
    const route = relative.replace(/\.mdx?$/, '').split(path.sep).join('/');
    return `](/zstar/${route}/${fragment ? `#${fragment}` : ''})`;
  });
  await mkdir(path.dirname(destination), { recursive: true });
  const frontmatter = `---
title: ${title}
description: ${JSON.stringify(description)}
editUrl: ${repositoryPrefix}${source}
---`;
  await writeFile(destination, `${frontmatter}\n\n${content}`);
}
