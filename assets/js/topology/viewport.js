/* assets/js/topology/viewport.js */
/* CrossWatch - Sync topology zoom and pan controls */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

const clamp = (value, min, max) => Math.min(max, Math.max(min, value));
const MIN_ZOOM = .5, MAX_ZOOM = 2.5;

export function graphViewBox(width, height, zoom, center = { x: .5, y: .5 }) {
  const scale = clamp(zoom, MIN_ZOOM, MAX_ZOOM);
  const viewWidth = width / scale, viewHeight = height / scale;
  const x = clamp(center.x, 0, 1), y = clamp(center.y, 0, 1);
  return { x: x * width - viewWidth / 2, y: y * height - viewHeight / 2, width: viewWidth, height: viewHeight, center: { x, y }, scale };
}

export function bindGraphViewport(graph, controls) {
  let zoom = 1, center = { x: .5, y: .5 }, gesture = null;
  const pointers = new Map();
  const slider = controls.querySelector('input[type="range"]');
  const output = controls.querySelector("output");
  const hint = controls.querySelector(".topology-pan-hint");
  const controller = new AbortController();
  const listen = (element, type, handler, options = {}) => element.addEventListener(type, handler, { signal: controller.signal, ...options });
  const svgOf = () => graph.querySelector("svg");
  const size = svg => ({ width: Number(svg.getAttribute("width")), height: Number(svg.getAttribute("height")) });
  const update = () => {
    const svg = svgOf();
    controls.querySelectorAll("button,input").forEach(element => { element.disabled = !svg; });
    graph.classList.toggle("is-pannable", !!svg);
    hint.hidden = !svg;
    slider.value = String(Math.round(zoom * 100));
    slider.setAttribute("aria-valuetext", `${slider.value}%`);
    output.value = `${slider.value}%`;
    if (!svg) return;
    const { width, height } = size(svg);
    const view = graphViewBox(width, height, zoom, center);
    center = view.center;
    svg.setAttribute("viewBox", `${view.x} ${view.y} ${view.width} ${view.height}`);
    controls.querySelector('[data-zoom="out"]').disabled = zoom <= MIN_ZOOM;
    controls.querySelector('[data-zoom="in"]').disabled = zoom >= MAX_ZOOM;
  };
  const graphPoint = (clientX, clientY) => {
    const svg = svgOf();
    const view = svg?.viewBox?.baseVal;
    if (!svg || !view?.width || !view?.height) return null;
    const rect = svg.getBoundingClientRect();
    const scale = Math.min(rect.width / view.width, rect.height / view.height);
    if (!(scale > 0)) return null;
    return {
      x: view.x + (clientX - rect.left - (rect.width - view.width * scale) / 2) / scale,
      y: view.y + (clientY - rect.top - (rect.height - view.height * scale) / 2) / scale,
    };
  };
  const keepUnder = (point, clientX, clientY) => {
    const svg = svgOf(), now = graphPoint(clientX, clientY);
    if (!svg || !point || !now) return;
    const { width, height } = size(svg);
    center = { x: center.x + (point.x - now.x) / width, y: center.y + (point.y - now.y) / height };
    update();
  };
  const setZoom = value => { zoom = clamp(value, MIN_ZOOM, MAX_ZOOM); update(); };
  const zoomAt = (value, clientX, clientY) => {
    const point = graphPoint(clientX, clientY);
    setZoom(value);
    keepUnder(point, clientX, clientY);
  };
  const reset = () => { zoom = 1; center = { x: .5, y: .5 }; update(); };
  const spread = () => {
    const [a, b] = [...pointers.values()];
    return { x: (a.x + b.x) / 2, y: (a.y + b.y) / 2, distance: Math.hypot(a.x - b.x, a.y - b.y) || 1 };
  };
  const startGesture = () => {
    if (pointers.size >= 2) {
      const mid = spread();
      gesture = { pinch: true, zoom, distance: mid.distance, point: graphPoint(mid.x, mid.y) };
    } else if (pointers.size === 1) {
      const [only] = pointers.values();
      gesture = { pinch: false, point: graphPoint(only.x, only.y) };
    } else gesture = null;
    graph.classList.toggle("is-dragging", !!gesture);
  };
  listen(slider, "input", () => setZoom(Number(slider.value) / 100));
  listen(controls, "click", event => {
    const action = event.target.closest("button[data-zoom]")?.dataset.zoom;
    if (action === "fit") reset();
    else if (action) setZoom(Math.round(zoom * 100 + (action === "in" ? 10 : -10)) / 100);
  });
  listen(graph, "pointerdown", event => {
    if ((event.pointerType === "mouse" && event.button !== 0) || !svgOf() || pointers.size >= 2) return;
    pointers.set(event.pointerId, { x: event.clientX, y: event.clientY });
    graph.setPointerCapture(event.pointerId);
    if (event.pointerType === "mouse") graph.focus({ preventScroll: true });
    startGesture();
    event.preventDefault();
  });
  listen(graph, "pointermove", event => {
    if (!pointers.has(event.pointerId) || !gesture) return;
    pointers.set(event.pointerId, { x: event.clientX, y: event.clientY });
    if (gesture.pinch && pointers.size >= 2) {
      const mid = spread();
      setZoom(gesture.zoom * mid.distance / gesture.distance);
      keepUnder(gesture.point, mid.x, mid.y);
    } else if (!gesture.pinch) keepUnder(gesture.point, event.clientX, event.clientY);
  });
  const release = event => {
    if (!pointers.delete(event.pointerId)) return;
    if (graph.hasPointerCapture(event.pointerId)) graph.releasePointerCapture(event.pointerId);
    startGesture();
  };
  listen(graph, "pointerup", release);
  listen(graph, "pointercancel", release);
  listen(graph, "lostpointercapture", release);
  listen(graph, "wheel", event => {
    if (!event.ctrlKey || !svgOf()) return;
    event.preventDefault();
    zoomAt(zoom * Math.exp(-event.deltaY / 200), event.clientX, event.clientY);
  }, { passive: false });
  listen(graph, "dblclick", event => {
    if (!svgOf()) return;
    event.preventDefault();
    if (zoom >= MAX_ZOOM) reset();
    else zoomAt(zoom * 1.5, event.clientX, event.clientY);
  });
  listen(graph, "keydown", event => {
    if (event.ctrlKey || event.metaKey || event.altKey) return;
    const moves = { ArrowLeft: [-1, 0], ArrowRight: [1, 0], ArrowUp: [0, -1], ArrowDown: [0, 1] };
    if (["+", "="].includes(event.key)) setZoom(zoom + .1);
    else if (event.key === "-") setZoom(zoom - .1);
    else if (["0", "Home"].includes(event.key)) reset();
    else if (moves[event.key]) {
      const [x, y] = moves[event.key];
      center = { x: center.x + x * .1 / zoom, y: center.y + y * .1 / zoom };
      update();
    } else return;
    event.preventDefault();
  });
  return { update, dispose() {
    pointers.forEach((_, id) => { if (graph.hasPointerCapture(id)) graph.releasePointerCapture(id); });
    pointers.clear();
    gesture = null;
    graph.classList.remove("is-dragging");
    controller.abort();
  } };
}
