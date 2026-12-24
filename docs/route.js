// The routing rules of kamiai, cut down to the four servers of the page. All 192 combinations of
// rules and running servers were compared with the real engine: see tests/landing_page.mjs.

const SERVERS = {
  laptop: { far: 1, paid: false },
  workstation: { far: 2, paid: false },
  openai: { far: 3, paid: true },
  anthropic: { far: 3, paid: true },
};
const REACH = { machine: 1, network: 2, anywhere: 3 };

// This machine comes first. Then, when price is no matter, a model of known strength goes ahead of
// one that kamiai knows nothing about.
const ORDER = ["laptop", "workstation", "openai", "anthropic"];
const ORDER_AT_ANY_PRICE = ["laptop", "openai", "anthropic", "workstation"];

function route({ place, spend, approved, running }) {
  let failed = null;
  for (const id of spend === "pay" ? ORDER_AT_ANY_PRICE : ORDER) {
    const { far, paid } = SERVERS[id];
    if (far > REACH[place] || (paid && spend === "free")) continue;
    if (paid && spend === "ask" && !approved) return { kind: "consent", who: id };
    if (running[id]) return { kind: "ok", who: id };
    // Local servers are looked for before the call, so one that is off is never tried.
    if (paid) failed = id;
  }
  if (failed) return { kind: "network", who: failed };
  return { kind: spend === "free" ? "nofree" : "noendpoint", who: "" };
}

if (typeof module !== "undefined") module.exports = { route, SERVERS, REACH };
