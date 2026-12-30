/* docs/assets/js/motion.js */
/* CrossWatch - Plays the request example once when it comes into view */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

const requestCard = document.querySelector(".request-card");
const requestSteps = [...requestCard.querySelectorAll(".request-steps li")];
const requestBar = requestCard.querySelector(".request-bar span");
const requestStatus = requestCard.querySelector(".request-status");

function showRequest(step, status, part) {
  requestSteps.forEach((item, index) => {
    item.classList.toggle(
      "is-done",
      index < step || step === requestSteps.length - 1,
    );
    item.classList.toggle(
      "is-current",
      index === step && step < requestSteps.length - 1,
    );
  });
  requestBar.style.transform = `scaleX(${part})`;
  requestStatus.textContent = status;
}
const requestPause = (duration) =>
  new Promise((resolve) => setTimeout(resolve, duration));
function requestDownload() {
  return new Promise((resolve) => {
    const started = performance.now();
    const tick = (now) => {
      const part = Math.min(1, Math.max(0, (now - started) / 3200));
      showRequest(2, `Downloading, ${Math.round(part * 100)}%`, part);
      if (part < 1) requestAnimationFrame(tick);
      else resolve();
    };
    requestAnimationFrame(tick);
  });
}
async function playRequest() {
  await requestPause(700);
  showRequest(1, "Found by Radarr", 0);
  await requestPause(1000);
  await requestDownload();
  await requestPause(350);
  showRequest(3, "Ready to watch", 1);
}
if (!matchMedia("(prefers-reduced-motion: reduce)").matches) {
  showRequest(0, "Sent to Radarr", 0);
  new IntersectionObserver(
    (entries, observer) => {
      if (!entries.some((entry) => entry.isIntersecting)) return;
      observer.disconnect();
      playRequest();
    },
    { threshold: 0.7 },
  ).observe(requestCard);
}
