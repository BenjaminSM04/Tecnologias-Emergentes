// Dashboard de Streaming Analytics - consume la API FastAPI.
// API_BASE vacio = mismo origen (Nginx hace proxy de /api hacia el contenedor de la API).
const API_BASE = window.API_BASE || "";
const COLORS = ["#e50914", "#f5c518", "#46d369", "#2f8fd8", "#b05cf0", "#ff8c42",
                "#00c2c7", "#ff5d8f", "#8bc34a", "#9a9a9a"];

Chart.defaults.color = "#cfcfcf";
Chart.defaults.borderColor = "#2e2e2e";

async function api(path, options) {
  const res = await fetch(API_BASE + path, options);
  if (!res.ok) throw new Error(`${res.status} ${await res.text()}`);
  return res.json();
}

const fmt = (n) => Number(n).toLocaleString("es-BO");
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) =>
  ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));

// ---------------------------------------------------------------- dashboard
async function loadDashboard() {
  const [summary, byYear, genres, countries, ratings] = await Promise.all([
    api("/api/stats/summary"), api("/api/stats/by-year"),
    api("/api/stats/top-genres?n=10"), api("/api/stats/top-countries?n=10"),
    api("/api/stats/ratings"),
  ]);

  const kpis = [
    ["Titulos", summary.total_titles], ["Peliculas", summary.movies],
    ["Series", summary.tv_shows], ["Paises", summary.countries],
    ["Generos", summary.genres], ["Duracion media (min)", summary.avg_movie_minutes],
  ];
  document.getElementById("kpis").innerHTML = kpis
    .map(([l, v]) => `<div class="kpi"><div class="v">${fmt(v)}</div><div class="l">${l}</div></div>`)
    .join("");

  new Chart(document.getElementById("chart-year"), {
    type: "line",
    data: {
      labels: byYear.years,
      datasets: Object.entries(byYear.series).map(([name, data], i) => ({
        label: name, data, borderColor: COLORS[i], backgroundColor: COLORS[i] + "55", fill: true, tension: .3,
      })),
    },
    options: { responsive: true, aspectRatio: 3 },
  });

  doughnut("chart-type", ["Peliculas", "Series"], [summary.movies, summary.tv_shows]);
  doughnut("chart-audience", ratings.audience.map((d) => d.label), ratings.audience.map((d) => d.value));
  bar("chart-genres", genres);
  bar("chart-countries", countries);
}

function doughnut(id, labels, data) {
  new Chart(document.getElementById(id), {
    type: "doughnut",
    data: { labels, datasets: [{ data, backgroundColor: COLORS, borderWidth: 0 }] },
    options: { plugins: { legend: { position: "bottom" } } },
  });
}

function bar(id, rows) {
  new Chart(document.getElementById(id), {
    type: "bar",
    data: {
      labels: rows.map((r) => r.label),
      datasets: [{ label: "Titulos", data: rows.map((r) => r.value), backgroundColor: COLORS[0] }],
    },
    options: {
      indexAxis: "y", maintainAspectRatio: false,
      plugins: { legend: { display: false } },
      scales: { y: { ticks: { autoSkip: false } } },
    },
  });
}

// ---------------------------------------------------------------- catalogo
let page = 1;
const SIZE = 15;

async function loadTitles() {
  const params = new URLSearchParams({ page, size: SIZE });
  const q = document.getElementById("q").value.trim();
  const type = document.getElementById("f-type").value;
  const genre = document.getElementById("f-genre").value.trim();
  if (q) params.set("q", q);
  if (type) params.set("type", type);
  if (genre) params.set("genre", genre);

  const data = await api(`/api/titles?${params}`);
  document.getElementById("titles-body").innerHTML = data.items.length
    ? data.items.map((t) => `
        <tr title="${esc(t.description)}">
          <td>${esc(t.title)}</td><td>${esc(t.type)}</td><td>${t.release_year}</td>
          <td>${esc(t.main_country)}</td><td>${esc(t.rating)}</td>
          <td><span class="badge ${esc(t.audience)}">${esc(t.audience)}</span></td>
          <td>${esc(t.listed_in)}</td>
        </tr>`).join("")
    : `<tr><td colspan="7" class="muted">Sin resultados</td></tr>`;

  const pages = Math.max(1, Math.ceil(data.total / SIZE));
  document.getElementById("page-info").textContent = `Pagina ${page} de ${pages} (${fmt(data.total)} titulos)`;
  document.getElementById("prev").disabled = page <= 1;
  document.getElementById("next").disabled = page >= pages;
}

document.getElementById("search-form").addEventListener("submit", (e) => { e.preventDefault(); page = 1; loadTitles(); });
document.getElementById("prev").addEventListener("click", () => { page--; loadTitles(); });
document.getElementById("next").addEventListener("click", () => { page++; loadTitles(); });

// ---------------------------------------------------------------- prediccion
let probaChart;

async function loadMetrics() {
  const m = await api("/api/model/metrics");
  const b = m.best_metrics;
  document.getElementById("model-metrics").innerHTML = `
    <p>Modelo: <b>${esc(m.best_model)}</b> &middot; entrenado: ${esc(m.trained_at.slice(0, 10))}</p>
    <p>Accuracy: <b>${(b.accuracy * 100).toFixed(1)}%</b> &middot; F1-macro: <b>${(b.f1_macro * 100).toFixed(1)}%</b>
       &middot; Train/Test: ${fmt(m.n_train)}/${fmt(m.n_test)}</p>`;
}

document.getElementById("predict-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  const box = document.getElementById("predict-result");
  try {
    const res = await api("/api/predict", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        description: document.getElementById("p-desc").value,
        listed_in: document.getElementById("p-genres").value,
        type: document.getElementById("p-type").value,
        release_year: Number(document.getElementById("p-year").value),
        duration_value: Number(document.getElementById("p-dur").value),
      }),
    });
    box.innerHTML = `Audiencia predicha: <b>${esc(res.audience)}</b>`;
    box.classList.remove("hidden");
    const labels = Object.keys(res.probabilities);
    const values = labels.map((k) => +(res.probabilities[k] * 100).toFixed(1));
    if (probaChart) probaChart.destroy();
    probaChart = new Chart(document.getElementById("chart-proba"), {
      type: "bar",
      data: { labels, datasets: [{ label: "Probabilidad (%)", data: values, backgroundColor: COLORS }] },
      options: { plugins: { legend: { display: false } }, scales: { y: { max: 100, beginAtZero: true } } },
    });
  } catch (err) {
    box.textContent = "Error: " + err.message;
    box.classList.remove("hidden");
  }
});

// ---------------------------------------------------------------- init
(async () => {
  const status = document.getElementById("api-status");
  try {
    const h = await api("/health");
    status.textContent = `API OK · datos ${h.data ? "✓" : "✗"} · modelo ${h.model ? "✓" : "✗"}`;
    status.className = "status ok";
    await Promise.all([loadDashboard(), loadTitles(), loadMetrics()]);
  } catch (err) {
    status.textContent = "API no disponible";
    status.className = "status err";
    console.error(err);
  }
})();
