// The demo on the landing page (docs/route.js) says what the engine says. The outcomes are those of
// landing_page.rs. Run with: node --test tests/landing_page.mjs
import assert from "node:assert";
import { readFileSync } from "node:fs";
import test from "node:test";
import vm from "node:vm";

const page = { module: { exports: {} } };
vm.runInNewContext(readFileSync(new URL("../docs/route.js", import.meta.url), "utf8"), page);
const { route } = page.module.exports;

test("the demo agrees with the engine", () => {
  const lines = readFileSync(new URL("landing_page.txt", import.meta.url), "utf8").trim().split(/\r?\n/);
  assert.equal(lines.length, 192);
  for (const line of lines) {
    const [spend, place, on, kind, who = ""] = line.split(" ");
    const [laptop, workstation, openai, anthropic] = [...on].map((x) => x === "1");
    const end = route({
      place,
      spend: spend === "yes" ? "ask" : spend,
      approved: spend === "yes",
      running: { laptop, workstation, openai, anthropic },
    });
    assert.equal(`${end.kind} ${end.who}`, `${kind} ${who}`, line);
  }
});
