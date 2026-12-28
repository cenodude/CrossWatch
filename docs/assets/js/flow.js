/* docs/assets/js/flow.js */
/* CrossWatch - Animated diagram of services syncing through CrossWatch */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

const flowStories = {
  sync: {
    ticket: "Watchlist",
    before: "Not on list",
    after: "On watchlist",
    ready: "Ready to sync",
    steps: [
      {
        from: "simkl",
        to: ["plex", "jellyfin", "floppy", "trakt"],
        status: "Syncing watchlists",
      },
    ],
  },
  watcher: {
    ticket: "Watched",
    before: "Not watched",
    after: "Watched",
    ready: "Watching Plex",
    steps: [
      {
        from: "plex",
        to: ["jellyfin", "floppy", "simkl", "trakt"],
        status: "Movie finished",
      },
    ],
  },
  scheduler: {
    ticket: "8/10",
    before: "Not rated",
    after: "Rated 8/10",
    ready: "Next sync at 3:00",
    planned: true,
    steps: [
      {
        from: "trakt",
        to: ["plex", "floppy", "simkl"],
        status: "Running 3:00 sync",
      },
    ],
  },
  automation: {
    ticket: "Watched",
    before: "Not watched",
    after: "Watched",
    ready: "2 steps planned",
    planned: true,
    steps: [
      { from: "plex", to: ["trakt"], status: "Step 1 of 2" },
      { from: "trakt", to: ["jellyfin"], status: "Step 2 of 2" },
    ],
  },
  household: {
    ready: "2 people linked",
    planned: true,
    people: {
      plex: "Carmen, Tom",
      jellyfin: "Carmen, Tom",
      trakt: "Carmen",
      simkl: "Tom",
    },
    steps: [
      {
        from: "plex",
        to: ["jellyfin", "trakt"],
        status: "Carmen’s movie",
        ticket: "Carmen",
        after: {
          plex: "Carmen ✓",
          jellyfin: "Carmen ✓",
          trakt: "Carmen ✓",
        },
      },
      {
        from: "plex",
        to: ["jellyfin", "simkl"],
        status: "Tom’s movie",
        ticket: "Tom",
        after: {
          plex: "Carmen ✓ Tom ✓",
          jellyfin: "Carmen ✓ Tom ✓",
          simkl: "Tom ✓",
        },
      },
    ],
  },
};
const flowBoard = document.querySelector("#flow-board");
const flowLines = flowBoard.querySelector(".flow-lines");
const flowHub = flowBoard.querySelector(".flow-hub");
const flowHubStatus = flowHub.querySelector(".flow-status");
const flowNodes = Object.fromEntries(
  [...flowBoard.querySelectorAll("[data-service]")].map((node) => [
    node.dataset.service,
    node,
  ]),
);
const flowButtons = [...document.querySelectorAll("[data-flow]")];
const flowReduced = matchMedia("(prefers-reduced-motion: reduce)");
const flowOrder = Object.keys(flowStories);
let flowRun = 0;
let flowStarted = false;
let flowActive = "sync";

function flowBox(element) {
  const board = flowBoard.getBoundingClientRect();
  const box = element.getBoundingClientRect();
  return {
    left: box.left - board.left,
    right: box.right - board.left,
    top: box.top - board.top,
    bottom: box.bottom - board.top,
    x: box.left - board.left + box.width / 2,
    y: box.top - board.top + box.height / 2,
  };
}
function flowPath(from, to) {
  const a = flowBox(from);
  const b = flowBox(to);
  const stacked = a.bottom < b.top || b.bottom < a.top;
  const sideways = a.right < b.left || b.right < a.left;
  const vertical = stacked && !sideways;
  const [start, end, crossStart, crossEnd] = vertical
    ? [a.y, b.y, a.x, b.x]
    : [a.x, b.x, a.y, b.y];
  const middle = vertical
    ? a.y < b.y
      ? (a.bottom + b.top) / 2
      : (a.top + b.bottom) / 2
    : a.x < b.x
      ? (a.right + b.left) / 2
      : (a.left + b.right) / 2;
  const point = (along, across) =>
    vertical ? `${across} ${along}` : `${along} ${across}`;
  const shift = crossEnd - crossStart;
  if (Math.abs(shift) < 1)
    return `M${point(start, crossStart)}L${point(end, crossEnd)}`;
  const radius = Math.min(14, Math.abs(shift) / 2);
  const forward = Math.sign(end - start) * radius;
  const turn = Math.sign(shift) * radius;
  return [
    `M${point(start, crossStart)}`,
    `L${point(middle - forward, crossStart)}`,
    `Q${point(middle, crossStart)} ${point(middle, crossStart + turn)}`,
    `L${point(middle, crossEnd - turn)}`,
    `Q${point(middle, crossEnd)} ${point(middle + forward, crossEnd)}`,
    `L${point(end, crossEnd)}`,
  ].join("");
}
function drawFlowLines() {
  flowLines.replaceChildren(
    ...Object.values(flowNodes).map((node) => {
      const line = document.createElementNS(
        "http://www.w3.org/2000/svg",
        "path",
      );
      line.setAttribute("d", flowPath(node, flowHub));
      return line;
    }),
  );
}
function setFlowNode(key, state, text) {
  flowNodes[key].dataset.state = state;
  flowNodes[key].querySelector(".flow-status").textContent = text;
}
function markFlowNode(story, step, key) {
  setFlowNode(key, "done", step.after?.[key] ?? story.after);
}
function flowServices(story) {
  return new Set(story.steps.flatMap(({ from, to }) => [from, ...to]));
}
function resetFlow(story) {
  const services = flowServices(story);
  flowBoard
    .querySelectorAll(".flow-ticket")
    .forEach((ticket) => ticket.remove());
  for (const key of Object.keys(flowNodes)) {
    const included = services.has(key);
    setFlowNode(
      key,
      included ? "idle" : "off",
      included ? (story.people?.[key] ?? story.before) : "Not included",
    );
  }
  flowHubStatus.textContent = story.ready;
}
function finishFlow(story) {
  for (const step of story.steps)
    for (const key of [step.from, ...step.to]) markFlowNode(story, step, key);
  flowHubStatus.textContent = "In sync";
}
function flowLength(path) {
  const line = document.createElementNS("http://www.w3.org/2000/svg", "path");
  line.setAttribute("d", path);
  return line.getTotalLength();
}
async function sendFlowTicket(path, text, duration = 1300) {
  const ticket = document.createElement("span");
  ticket.className = "flow-ticket";
  ticket.textContent = text;
  ticket.style.offsetPath = `path("${path}")`;
  flowBoard.append(ticket);
  await ticket
    .animate([{ offsetDistance: "0%" }, { offsetDistance: "100%" }], {
      duration,
      easing: "linear",
      fill: "both",
    })
    .finished.catch(() => {});
  ticket.remove();
}
const flowPause = (duration) =>
  new Promise((resolve) => setTimeout(resolve, duration));

function selectFlow(name) {
  flowActive = name;
  flowButtons.forEach((button) => {
    const selected = button.dataset.flow === name;
    button.classList.toggle("active", selected);
    button.setAttribute("aria-pressed", String(selected));
  });
  document
    .querySelectorAll("[data-flow-caption]")
    .forEach((caption) =>
      caption.classList.toggle("active", caption.dataset.flowCaption === name),
    );
}
async function playFlowStep(story, step, run) {
  if (story.planned) flowHubStatus.textContent = step.status;
  const text = step.ticket ?? story.ticket;
  await sendFlowTicket(flowPath(flowNodes[step.from], flowHub), text);
  if (run !== flowRun) return;
  flowHubStatus.textContent = step.status;
  await flowPause(450);
  if (run !== flowRun) return;
  const paths = step.to.map((key) => flowPath(flowHub, flowNodes[key]));
  const lengths = paths.map(flowLength);
  const longest = Math.max(...lengths);
  await Promise.all(
    step.to.map(async (key, index) => {
      await sendFlowTicket(
        paths[index],
        text,
        (1500 * lengths[index]) / longest,
      );
      if (run === flowRun) markFlowNode(story, step, key);
    }),
  );
}
async function playFlow(name, tour = false) {
  const run = ++flowRun;
  const story = flowStories[name];
  selectFlow(name);
  resetFlow(story);
  if (flowReduced.matches) {
    finishFlow(story);
    return;
  }
  await flowPause(700);
  if (run !== flowRun) return;
  for (const step of story.steps) {
    markFlowNode(story, step, step.from);
    await flowPause(350);
    if (run !== flowRun) return;
    await playFlowStep(story, step, run);
    if (run !== flowRun) return;
  }
  flowHubStatus.textContent = "In sync";
  const next = flowOrder[flowOrder.indexOf(name) + 1];
  if (!tour || !next) return;
  await flowPause(2400);
  if (run === flowRun) playFlow(next, true);
}

flowButtons.forEach((button) =>
  button.addEventListener("click", () => {
    flowStarted = true;
    playFlow(button.dataset.flow);
  }),
);
let flowWidth = 0;
new ResizeObserver(() => {
  drawFlowLines();
  const width = flowBoard.clientWidth;
  if (flowWidth && width !== flowWidth && flowStarted) {
    flowRun += 1;
    resetFlow(flowStories[flowActive]);
    finishFlow(flowStories[flowActive]);
  }
  flowWidth = width;
}).observe(flowBoard);
if (!flowReduced.matches) {
  resetFlow(flowStories.sync);
  new IntersectionObserver(
    (entries, observer) => {
      if (!entries.some((entry) => entry.isIntersecting)) return;
      observer.disconnect();
      if (flowStarted) return;
      flowStarted = true;
      playFlow("sync", true);
    },
    { threshold: 0.4 },
  ).observe(flowBoard);
}
