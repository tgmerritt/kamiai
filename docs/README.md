# Landing page

The page of kamiai: plain HTML, CSS and JavaScript, with no build step and nothing loaded from other sites. It is served in two places from this folder:

- https://kamiai.tgmerritt.com, by a Cloudflare Worker with static files. To publish a change: `npx wrangler deploy -c docs/wrangler.toml`
- https://tgmerritt.github.io/kamiai/, by GitHub Pages, after every push to `main`

`route.js` is the router of the demo. `tests/landing_page.rs` holds the outcomes of the real engine in all 192 cases, and `tests/landing_page.mjs` compares the demo with them, so change the three together.

The typefaces are Zen Kaku Gothic New and M PLUS 1 Code, cut down to the letters of the page (`fonts/OFL.txt`). For a new letter, cut them again with `pyftsubset`.
