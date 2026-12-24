const rows = document.getElementById("rows");
const form = document.getElementById("request");
const said = document.getElementById("said");
const value = document.getElementById("value");
const yes = document.getElementById("yes");
let approved = false;

const MODEL = { openai: ["GPT-6.1 Terra", "$0.02"], anthropic: ["Claude Sonnet 5.6", "$0.05"] };
const PLACE_CODE = { machine: "LocalMachineOnly", network: "PrivateNetwork", anywhere: "Any" };
const SPEND_CODE = { free: "FreeOnly", ask: "FreePreferredWithConsent", pay: "Unrestricted" };

function sentence(end, rules) {
  const [model, price] = MODEL[end.who] ?? [];
  switch (end.kind) {
    case "ok":
      if (end.who === "laptop") return "Your local server answers. It is free, and nothing leaves this machine.";
      if (end.who === "workstation") return "Your workstation answers. It is free, and nothing leaves your network.";
      return rules.spend === "pay" && rules.running.workstation
        ? `${model} answers, for about ${price}. The workstation is free, but at any price kamiai prefers a model whose strength it knows.`
        : `${model} answers, for about ${price}.`;
    case "consent":
      return "Only paid models are left, so kamiai asks before it sends anything.";
    case "nofree":
      return "Nothing free is running where this prompt may go. The call fails, and nothing is sent.";
    case "noendpoint":
      return "Nothing is running where this prompt may go. The call fails, and nothing is sent.";
    default:
      return "Neither paid service can be reached, so the call fails.";
  }
}

function rust(end) {
  switch (end.kind) {
    case "ok":
      return `Ok(InferenceResponse { endpoint_id: "${end.who}", was_free: ${!SERVERS[end.who].paid}, .. })`;
    case "consent":
      return "Err(Error::ConsentRequired(quote))";
    case "nofree":
      return "Err(Error::NoFreeEndpoint)";
    case "noendpoint":
      return "Err(Error::NoEndpoint)";
    default:
      return `Err(Error::Network { endpoint: "${end.who}", kind: NetworkKind::Refused, .. })`;
  }
}

function show() {
  const running = {};
  for (const row of rows.children) running[row.dataset.id] = row.querySelector("input").checked;
  const rules = { place: form.elements.place.value, spend: form.elements.spend.value, approved, running };
  const end = route(rules);
  const reach = REACH[rules.place];
  const mayPay = rules.spend === "pay" || (rules.spend === "ask" && approved);
  rows.dataset.place = reach;
  rows.dataset.price = mayPay ? "open" : rules.spend === "ask" ? "ask" : "shut";

  for (const row of rows.children) {
    const id = row.dataset.id;
    const { far, paid } = SERVERS[id];
    const tooFar = Math.max(0, far - reach);
    const tooDear = paid && !mayPay ? 2 : 0;
    const strip = row.querySelector(".strip");
    let state = "fits";
    let why = "Fits too";
    let out = Math.max(tooFar, tooDear);
    if (!running[id]) {
      state = "off";
      why = "Skipped";
      out = 3;
    } else if (out) {
      state = `${tooFar ? "far" : ""} ${tooDear ? "paid" : ""}`.trim();
      why = tooFar
        ? reach === 1 ? "Not on this machine" : "Outside your network"
        : rules.spend === "ask" ? "Needs your yes" : "Costs money";
    } else if (end.kind === "ok" && end.who === id) {
      state = "chosen";
      why = "Answers";
    }
    row.dataset.state = state;
    strip.style.setProperty("--out", out);
    row.querySelector(".why").textContent = why;
  }

  said.textContent = sentence(end, rules);
  value.textContent = rust(end);
  yes.hidden = end.kind !== "consent";
  if (!yes.hidden) yes.textContent = `Approve about ${MODEL[end.who][1]}`;
  document.getElementById("code-place").textContent = PLACE_CODE[rules.place];
  document.getElementById("code-spend").textContent = SPEND_CODE[rules.spend];
}

// A yes is for one request, so a changed request asks again.
form.addEventListener("change", () => { approved = false; show(); });
rows.addEventListener("change", show);
form.addEventListener("submit", (e) => e.preventDefault());
yes.addEventListener("click", () => { approved = true; show(); });

for (const button of document.querySelectorAll("[data-copy]")) {
  button.addEventListener("click", async () => {
    try {
      await navigator.clipboard.writeText(document.getElementById(button.dataset.copy).textContent);
      button.textContent = "Copied";
    } catch {
      button.textContent = "Select and copy";
    }
    setTimeout(() => { button.textContent = "Copy"; }, 2000);
  });
}

// Once, at the start: the strips slide into place.
for (const row of rows.children) row.querySelector(".strip").style.setProperty("--out", 3);
requestAnimationFrame(() => setTimeout(show, 250));
