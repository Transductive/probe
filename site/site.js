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

// Illustrate these three fixed expressions locally. The page never contacts a query service.
const input = Array.from({ length: 12 }, (_, index) => index + 1);
const examples = {
    even: {
        expression: "n", filter: " WHERE n % 2 = 0",
        rows: input.filter(n => n % 2 === 0),
        target: n => n % 2 === 0 ? n / 2 - 1 : null,
    },
    square: {
        expression: "n * n AS square",
        rows: input.map(n => n * n),
        target: n => n - 1,
    },
    sum: {
        expression: "SUM(n) AS total",
        rows: [input.reduce((sum, n) => sum + n, 0)],
        target: () => 0,
    },
};

function cell(value) {
    const span = document.createElement("span");
    span.textContent = value;
    return span;
}

const choices = document.querySelectorAll("[data-query]");
function showQuery(name) {
    const { expression, filter = "", rows, target } = examples[name];
    const sql = `SELECT ${expression} FROM generate_series(1, 12) AS t(n)${filter}`;
    const diagram = document.querySelector(".query svg");
    diagram.replaceChildren();
    const source = input.map((n, index) => {
        const span = cell(n);
        const to = target(n);
        if (to === null) return span;
        span.className = "selected";
        const line = document.createElementNS("http://www.w3.org/2000/svg", "path");
        const x = 100 * (index + 0.5) / input.length;
        const y = 100 * (to + 0.5) / rows.length;
        line.setAttribute("d", `M${x} 0 C${x} 25 ${y} 25 ${y} 50`);
        diagram.append(line);
        return span;
    });
    document.querySelector("#source").replaceChildren(...source);
    document.querySelector("#result").replaceChildren(...rows.map(cell));
    document.querySelector("#sql").textContent = sql;
    document.querySelector("#count").textContent = rows.length + (rows.length === 1 ? " row" : " rows");
    document.querySelector("#values").textContent = "Result values: " + rows.join(", ");
    const body = JSON.stringify({ catalog: "local", database: "public", sql });
    document.querySelector("#request").textContent = [
        "curl --http2-prior-knowledge -X POST http://localhost:8080/v1/query",
        "  -H 'Content-Type: application/json'",
        `  -d '${body}'`,
    ].join(" \\\n");
    for (const button of choices) {
        button.setAttribute("aria-pressed", button.dataset.query === name);
    }
}

for (const button of choices) {
    button.addEventListener("click", () => showQuery(button.dataset.query));
}
showQuery("even");
document.querySelector("#example").hidden = false;
