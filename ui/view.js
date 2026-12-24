import { App, applyDocumentTheme, applyHostStyleVariables } from "@modelcontextprotocol/ext-apps";
import { Terminal } from "@xterm/xterm";
import "./view.css";

const $ = (id) => document.getElementById(id);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

const PALETTE = {
  dark: {
    black: "#3b3b3b", red: "#e5786d", green: "#7fbf7f", yellow: "#d6b36a", blue: "#7aa7d9", magenta: "#bd93c9", cyan: "#74b9b5", white: "#cfcfcf",
    brightBlack: "#8a8a8a", brightRed: "#f0938a", brightGreen: "#9bd49b", brightYellow: "#e6c885", brightBlue: "#9bc0ea", brightMagenta: "#d1acdb", brightCyan: "#93d0cc", brightWhite: "#f2f2f2",
  },
  light: {
    black: "#2b2b2b", red: "#b93a2c", green: "#2f7d3b", yellow: "#8d6508", blue: "#2a64a8", magenta: "#8a4799", cyan: "#1d7672", white: "#6e6e6e",
    brightBlack: "#7a7a7a", brightRed: "#cf4a3b", brightGreen: "#3a9148", brightYellow: "#a1760f", brightBlue: "#3877c0", brightMagenta: "#9e58ad", brightCyan: "#268883", brightWhite: "#3d3d3d",
  },
};

const term = new Terminal({
  cols: 100, rows: 18, scrollback: 10000, disableStdin: true, convertEol: true, allowTransparency: true,
  cursorInactiveStyle: "none", minimumContrastRatio: 3, fontSize: 12, lineHeight: 1.25,
});

// The host's colours may be oklch() or color-mix(); xterm wants hex.
const pixel = document.createElement("canvas").getContext("2d", { willReadFrequently: true });
function hex(name, fallback) {
  pixel.clearRect(0, 0, 1, 1);
  pixel.fillStyle = fallback;
  pixel.fillStyle = getComputedStyle(document.documentElement).getPropertyValue(name).trim() || fallback;
  pixel.fillRect(0, 0, 1, 1);
  return "#" + [...pixel.getImageData(0, 0, 1, 1).data.slice(0, 3)].map((v) => v.toString(16).padStart(2, "0")).join("");
}

function theme(ctx) {
  if (ctx?.theme) applyDocumentTheme(ctx.theme);
  if (ctx?.styles?.variables) applyHostStyleVariables(ctx.styles.variables);
  const dark = ctx?.theme ? ctx.theme === "dark" : matchMedia("(prefers-color-scheme: dark)").matches;
  const text = hex("--color-text-primary", dark ? "#e6e6e6" : "#222222");
  term.options.theme = {
    ...PALETTE[dark ? "dark" : "light"], foreground: text,
    background: hex("--color-background-primary", dark ? "#111111" : "#ffffff") + "00", // transparent; still used for contrast
    cursor: "#00000000", selectionBackground: text + "30",
    scrollbarSliderBackground: text + "20", scrollbarSliderHoverBackground: text + "40", scrollbarSliderActiveBackground: text + "50",
  };
  const mono = getComputedStyle(document.documentElement).getPropertyValue("--font-mono").trim();
  term.options.fontFamily = `${mono ? mono + ", " : ""}ui-monospace, Menlo, monospace`;
}
theme();
term.open($("term"));

// The job's terminal has a fixed width, so fit by font size.
function fit() {
  const screen = $("term").querySelector(".xterm-screen");
  const room = $("term").clientWidth - 14; // the scrollbar
  if (!screen?.offsetWidth || room <= 0) return;
  const size = Math.max(5, Math.min(13, Math.floor((room / (screen.offsetWidth / term.options.fontSize)) * 4) / 4));
  if (Math.abs(size - term.options.fontSize) >= 0.25) term.options.fontSize = size;
  grow();
}

let used = 0;
function grow() {
  const b = term.buffer.active;
  const full = b.type === "alternate" || b.baseY > 0;
  used = Math.max(used, full ? term.rows : b.cursorY + (b.cursorX > 0 ? 1 : 0));
  const screen = $("term").querySelector(".xterm-screen");
  $("term").style.height = `${Math.ceil((screen.offsetHeight / term.rows) * used)}px`;
}
new ResizeObserver(fit).observe($("term"));
term.onRender(grow);

let last;
function paint() {
  if (!last) return;
  const s = Math.max(0, Math.floor(((last.ended_at || Date.now()) - last.started_at) / 1000));
  const took = `${Math.floor(s / 60)}:${String(s % 60).padStart(2, "0")}`;
  const ok = last.status.startsWith("exited 0");
  $("on").textContent = last.on === "local" ? "This machine" : last.on.replace(/^.*@/, "");
  $("on").title = last.cmd;
  $("time").textContent = last.live ? took : ok ? `finished in ${took}` : last.status === "job not found" ? last.status : `${last.status} after ${took}`;
  $("dot").className = last.live ? "live" : ok ? "" : "bad";
}

const text = (r) => (r.content ?? []).filter((c) => c.type === "text").map((c) => c.text).join("\n");

async function follow(app, job) {
  let offset = 0, failures = 0;
  for (;;) {
    try {
      const r = await app.callServerTool({ name: "tail_view_poll", arguments: { job, offset, stored: last?.raw === false } });
      if (r.isError) throw new Error(text(r));
      last = JSON.parse(text(r));
      failures = 0;
      if (last.cols !== term.cols || last.rows !== term.rows) {
        term.resize(last.cols, last.rows);
        fit();
      }
      if (last.reset) term.reset();
      if (last.data) term.write(Uint8Array.from(atob(last.data), (c) => c.charCodeAt(0)));
      offset = last.next;
      paint();
      if (last.done) return;
    } catch (e) {
      // The page outlives the agent's session, and only that session can reach the job.
      if (/declined|approval/i.test(e?.message)) {
        // The host asks the user before each call here: never ask again.
        $("dot").className = "";
        $("time").textContent = "live view not allowed";
        return;
      }
      failures++;
      $("dot").className = "";
      $("time").textContent = "not reachable, retrying";
      $("time").title = String(e?.message ?? e);
      await sleep(Math.min(30000, 1000 * 2 ** failures));
    }
  }
}

const app = new App({ name: "tail-view", version: "0.1.0" }, { availableDisplayModes: ["inline", "fullscreen"] });
let started = false;
app.ontoolresult = (r) => {
  if (started) return;
  // Without _meta: the last text item is ours alone, the ones before it quote the command.
  const said = (r.content ?? []).filter((c) => c.type === "text").at(-1)?.text ?? "";
  const job = r._meta?.job || /^view of job (j[0-9a-f]+)$/.exec(said)?.[1];
  if (!job) {
    $("time").textContent = "not started";
    $("dot").className = "bad";
    term.write(text(r));
    return;
  }
  started = true;
  follow(app, job);
};
app.onhostcontextchanged = () => {
  const ctx = app.getHostContext();
  theme(ctx);
  $("full").textContent = ctx?.displayMode === "fullscreen" ? "Close" : "Expand";
};

async function connect() {
  await app.connect();
  const ctx = app.getHostContext();
  theme(ctx);
  fit();
  if (!ctx?.availableDisplayModes?.includes("fullscreen")) return;
  $("full").hidden = false;
  $("full").onclick = () => app.requestDisplayMode({ mode: app.getHostContext()?.displayMode === "fullscreen" ? "inline" : "fullscreen" });
}
connect();
setInterval(() => last?.live && paint(), 1000);
