# Documentation

Run commands from the repository root:

```sh
just docs
pnpm --filter zstar-docs run preview
```

The build installs locked pnpm dependencies and writes the site to `docs/dist`.
Preview it at `http://localhost:4321/zstar/`. For live editing after the initial
build, run `pnpm --filter zstar-docs run dev`.

The portal publishes the format specification and SDK documentation.
Edit the specification in `spec/draft.md` and SDK docs in their package READMEs.
`docs/scripts/sync-content.mjs` copies these sources into ignored `reference/`
and `sdks/` content directories before builds. Restart the development server
after changing those sources.

The [documentation workflow](../.github/workflows/docs.yml) builds pull requests
and deploys pushes or manual runs on `main` to
<https://brian14708.github.io/zstar/>.
