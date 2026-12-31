for (const button of document.querySelectorAll(".snippet button")) {
    const code = button.closest(".snippet").querySelector("code");
    let reset;
    button.hidden = false;
    button.addEventListener("click", async () => {
        try {
            await navigator.clipboard.writeText(code.textContent);
            button.textContent = "Copied";
        } catch {
            const range = document.createRange();
            range.selectNodeContents(code);
            window.getSelection().removeAllRanges();
            window.getSelection().addRange(range);
            button.textContent = "Select & copy";
        }
        clearTimeout(reset);
        reset = setTimeout(() => { button.textContent = "Copy"; }, 2000);
    });
}

// Synthetic excerpts of QueryActivity and EngineLoad from a single backend.
// All engines have running work, a fresh CPU sample and shared pool headroom.
const queries = [
    { id: "d7f45a61-285c-4536-a7d6-f93daf68f419", transport: "HTTP / SQL", engine_uuid: "c75af9b3-a4a9-4bec-ba88-a9284dcdd084" },
    { id: "632b10ec-8303-43c3-b34d-eebe6ad16329", transport: "GraphQL", engine_uuid: "102d3365-746d-441d-9102-faa9d5d57bd1" },
    { id: "a1897934-928c-4d94-bd28-c4b5a8dadbf4", transport: "Arrow Flight", engine_uuid: "fd4bf282-61a9-4807-8627-50785147a8e8" },
];
const GiB = 1024 ** 3;
const engines = [
    { id: 0, uuid: "fd4bf282-61a9-4807-8627-50785147a8e8", active_queries: 2, cpu_utilization: 0.51, memory_utilization: 0.34, spill: 0 },
    { id: 1, uuid: "c75af9b3-a4a9-4bec-ba88-a9284dcdd084", active_queries: 3, cpu_utilization: 0.92, memory_utilization: 0.62, spill: 1 },
    { id: 2, uuid: "102d3365-746d-441d-9102-faa9d5d57bd1", active_queries: 4, cpu_utilization: 0.67, memory_utilization: 0.88, spill: 2 },
].map(engine => ({
    ...engine,
    concurrency_limit: 4, cpu_threshold: 0.85, memory_threshold: 0.85,
    storage: { spill_bytes: engine.spill * GiB, spill_limit_bytes: 8 * GiB },
}));

// Match the maximum normalized pressure in src/local/engine.rs, including equality.
function readEngine(engine) {
    const { storage } = engine;
    const metrics = [
        ["Query slots", engine.active_queries, engine.concurrency_limit, ""],
        ["CPU", engine.cpu_utilization, engine.cpu_threshold, "%"],
        ["Reserved memory", engine.memory_utilization, engine.memory_threshold, "%"],
        ["Spill", storage.spill_bytes / GiB, storage.spill_limit_bytes / GiB, " GiB"],
    ].map(([label, value, limit, unit]) => ({
        label,
        reading: unit === "%"
            ? `${Math.round(value * 100)}% / ${Math.round(limit * 100)}%`
            : `${value}${unit} / ${limit}${unit}`,
        pressure: limit > 0 ? value / limit : 0,
    }));
    const saturation = Math.max(...metrics.map(m => m.pressure));
    const name = "Engine " + String(engine.id + 1).padStart(2, "0");
    return { name, metrics, saturation, status: saturation >= 1 ? "Saturated" : "Active" };
}

function element(tag, text, style) {
    const node = document.createElement(tag);
    node.textContent = text;
    if (style) node.className = style;
    return node;
}

function meter({ label, reading, pressure }) {
    const row = element("div", "", pressure >= 1 ? "metric hot" : "metric");
    const track = element("div", "", "track");
    track.setAttribute("aria-hidden", "true");
    const fill = element("div", "", "fill");
    // Put the threshold at 80% of the track so readings can extend beyond it.
    fill.style.width = Math.min(100, 80 * pressure) + "%";
    track.append(fill);
    row.append(element("span", label), element("span", reading), track);
    return row;
}

const cards = engines.map(engine => {
    const { name, status, saturation } = readEngine(engine);
    const card = element("div", "", saturation >= 1 ? "hot" : "");
    card.title = engine.uuid;
    card.append(element("strong", name), element("small", status));
    document.querySelector("#engines").append(card);
    return card;
});

const routes = document.querySelector(".routes");
const traces = queries.map((query, index) => {
    const engine = engines.find(item => item.uuid === query.engine_uuid);
    const button = element("button", query.transport);
    button.type = "button";
    button.title = query.id;
    button.append(element("small", query.id.slice(0, 8)));
    button.addEventListener("click", () => selectQuery(index));
    document.querySelector("#queries").append(button);

    const line = document.createElementNS("http://www.w3.org/2000/svg", "path");
    const from = (index + 0.5) * 100 / queries.length;
    const to = (engine.id + 0.5) * 100 / engines.length;
    line.setAttribute("d", `M${from} 0 C${from} 24 ${to} 22 ${to} 46`);
    routes.append(line);
    return { query, engine, button, line };
});

function selectQuery(index) {
    const { query, engine, line } = traces[index];
    traces.forEach((trace, i) => {
        trace.button.setAttribute("aria-pressed", i === index);
        trace.line.classList.toggle("selected", i === index);
    });
    routes.append(line);
    cards.forEach((card, i) => card.classList.toggle("selected", engine.id === i));
    const { name, status, saturation, metrics } = readEngine(engine);
    const reasons = metrics.filter(m => m.pressure >= 1)
        .map(m => m.label === "CPU" ? "CPU" : m.label.toLowerCase());
    document.querySelector("#assignment").textContent = `${query.id.slice(0, 8)} → ${name} · ${engine.uuid.slice(0, 8)}`;
    const state = document.querySelector("#state");
    state.textContent = `${status} · ${saturation.toFixed(2)}×`;
    state.classList.toggle("hot", saturation >= 1);
    document.querySelector("#meters").replaceChildren(...metrics.map(meter));
    document.querySelector("#reason").textContent = reasons.length
        ? `${name} has reached its limit for ${reasons.join(" and ")}. With admission enabled, Probe skips it for new work.`
        : "All four readings are below their limits. This engine can accept new work in this snapshot.";
}

selectQuery(0);
document.querySelector("#example").hidden = false;
