# Zstar documentation

## Edit the sources

- Edit the [home page](src/content/docs/index.mdx), [Quickstart](src/content/docs/quickstart.mdx),
  [External sources](src/content/docs/external-sources.mdx) and
  [sidebar navigation](astro.config.mjs) here.
- Edit the [format specification](../spec/draft.md) and the
  [Rust](../crates/zstar/README.md), [Python](../python/README.md) and
  [Go](../go/README.md) guides in their source files.

The [sync script](scripts/sync-content.mjs) copies the specification and guides
into `src/content/docs/{reference,sdks}/` and rewrites links when the site
builds or the development server starts. Those directories are generated and
ignored by Git. Restart the server after editing a copied source. Both commands
use `--force` because cached Markdown can reference an outdated Expressive Code
stylesheet after a theme change.

## Build and preview

Run these commands from the repository root. The docs shell includes Node.js,
pnpm and just. The full `nix develop` shell also works.

```sh
nix develop .#docs
just docs
pnpm --filter zstar-docs run preview
```

`just lint-docs` installs the locked dependencies, checks peer dependencies
and runs `astro check` with Astro’s strictest TypeScript preset. Warnings
and errors fail the check. `just docs` also builds the site in `docs/dist/`.

Open <http://localhost:4321/zstar/> to preview it. For live editing, run
`pnpm --filter zstar-docs run dev` in place of the preview command.

The [documentation workflow](../.github/workflows/docs.yml) builds pull
requests and publishes <https://brian14708.github.io/zstar/> on pushes or
manual runs on `main`.
