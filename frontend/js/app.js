/* ═══════════════════════════════════════════════════════
   FraudOut Dashboard — JavaScript
   ═══════════════════════════════════════════════════════ */

// ─── State ───
let currentJobId = null;
let allTransactions = [];
let filteredTransactions = [];
let currentPage = 1;
const PAGE_SIZE = 25;
let sortField = "truth_score_prob";
let sortAsc = false;
const charts = {};

// Get user identity from session (set by login page)
function getUserId() {
    return sessionStorage.getItem("fraudout_user") || "demo_user";
}

// Wrapper that adds user ID header to all API calls
function apiFetch(url, options = {}) {
    options.headers = options.headers || {};
    options.headers["X-User-Id"] = getUserId();
    return fetch(url, options);
}

// ─── User Profile & Logout ───
function initUserProfile() {
    const user = getUserId();
    const displayName = user === "demo_user" ? "Demo User" : user;
    const nameEl = document.getElementById("userName");
    const dropdownNameEl = document.getElementById("dropdownName");
    if (nameEl) nameEl.textContent = displayName;
    if (dropdownNameEl) dropdownNameEl.textContent = displayName;
}

function toggleUserMenu() {
    document.getElementById("userProfile").classList.toggle("open");
}

function handleLogout() {
    sessionStorage.removeItem("fraudout_auth");
    sessionStorage.removeItem("fraudout_user");
    window.location.href = "/";
}

// Close dropdown when clicking outside
document.addEventListener("click", (e) => {
    const profile = document.getElementById("userProfile");
    if (profile && !profile.contains(e.target)) {
        profile.classList.remove("open");
    }
});

// Init on load
initUserProfile();

// ─── Chart.js global defaults ───
Chart.defaults.color = "#8892b0";
Chart.defaults.borderColor = "rgba(108, 99, 255, 0.1)";
Chart.defaults.font.family = "'Inter', sans-serif";
Chart.defaults.font.size = 12;
Chart.defaults.plugins.legend.labels.usePointStyle = true;
Chart.defaults.plugins.legend.labels.padding = 14;

// ─── DOM refs ───
const $dropzone      = document.getElementById("dropzone");
const $fileInput      = document.getElementById("fileInput");
const $browseBtn      = document.getElementById("browseBtn");
const $sampleBtn      = document.getElementById("sampleBtn");
const $uploadSection  = document.getElementById("uploadSection");
const $dashboard      = document.getElementById("dashboard");
const $processing     = document.getElementById("processingOverlay");
const $processingText = document.getElementById("processingStatus");
const $jobSelector    = document.getElementById("jobSelector");
const $tableBody      = document.getElementById("txnTableBody");
const $tableFilter    = document.getElementById("tableFilter");
const $tableSearch    = document.getElementById("tableSearch");
const $prevPage       = document.getElementById("prevPage");
const $nextPage       = document.getElementById("nextPage");
const $pageInfo       = document.getElementById("pageInfo");

// ─── Init ───
$browseBtn.addEventListener("click", () => $fileInput.click());
$fileInput.addEventListener("change", handleFileSelect);
$sampleBtn.addEventListener("click", handleSampleData);
$tableFilter.addEventListener("change", applyFilters);
$tableSearch.addEventListener("input", applyFilters);
$prevPage.addEventListener("click", () => changePage(-1));
$nextPage.addEventListener("click", () => changePage(1));
$jobSelector.addEventListener("change", handleJobChange);

// Drag & drop
$dropzone.addEventListener("click", () => $fileInput.click());
$dropzone.addEventListener("dragover", e => { e.preventDefault(); $dropzone.classList.add("drag-over"); });
$dropzone.addEventListener("dragleave", () => $dropzone.classList.remove("drag-over"));
$dropzone.addEventListener("drop", e => {
    e.preventDefault();
    $dropzone.classList.remove("drag-over");
    if (e.dataTransfer.files.length) {
        $fileInput.files = e.dataTransfer.files;
        handleFileSelect();
    }
});

// Sortable headers
document.querySelectorAll("th.sortable").forEach(th => {
    th.addEventListener("click", () => {
        const field = th.dataset.sort;
        if (sortField === field) sortAsc = !sortAsc;
        else { sortField = field; sortAsc = false; }
        applyFilters();
    });
});

// ─── File Upload ───
async function handleFileSelect() {
    const file = $fileInput.files[0];
    if (!file) return;
    showProcessing("Uploading " + file.name + " to HDFS...");

    const formData = new FormData();
    formData.append("file", file);

    try {
        const res = await apiFetch("/api/upload", { method: "POST", body: formData });
        const data = await res.json();
        if (!res.ok) throw new Error(data.error || "Upload failed");

        $processingText.textContent = `Found ${data.fraud_count} fraudulent transactions (${data.fraud_rate}%)`;
        await loadResults(data.job_id);
        await refreshJobList();
        loadHdfsFiles();  // refresh HDFS panel
    } catch (err) {
        hideProcessing();
        alert("Error: " + err.message);
    }
}

// ─── Sample Data ───
async function handleSampleData() {
    showProcessing("Generating 200 sample transactions...");

    try {
        const res = await apiFetch("/api/sample", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ count: 200 }),
        });
        const data = await res.json();
        if (!res.ok) throw new Error(data.error || "Failed");

        $processingText.textContent = `Found ${data.fraud_count} fraudulent transactions (${data.fraud_rate}%)`;
        await loadResults(data.job_id);
        await refreshJobList();
    } catch (err) {
        hideProcessing();
        alert("Error: " + err.message);
    }
}

// ─── Load Results ───
async function loadResults(jobId) {
    try {
        const res = await apiFetch(`/api/results/${jobId}`);
        const data = await res.json();
        if (!res.ok) throw new Error(data.error || "Failed to load");

        currentJobId = jobId;
        allTransactions = data.transactions || [];
        renderDashboard(data.analytics);
        applyFilters();

        $uploadSection.style.display = "none";
        $dashboard.style.display = "block";
        hideProcessing();
    } catch (err) {
        hideProcessing();
        alert("Error loading results: " + err.message);
    }
}

// ─── Job Selector ───
async function refreshJobList() {
    try {
        const res = await apiFetch("/api/jobs");
        const jobs = await res.json();
        $jobSelector.innerHTML = "";
        jobs.reverse().forEach(j => {
            const opt = document.createElement("option");
            opt.value = j.job_id;
            opt.textContent = `${j.filename} (${j.transaction_count} txns, ${j.fraud_rate}% fraud)`;
            if (j.job_id === currentJobId) opt.selected = true;
            $jobSelector.appendChild(opt);
        });
    } catch (err) {
        console.error("Failed to refresh jobs:", err);
    }
}


// ─── HDFS File Manager ───

async function loadHdfsFiles() {
    try {
        const res = await apiFetch("/api/files");
        const data = await res.json();
        const files = data.files || [];
        const stats = data.stats || {};

        const manager = document.getElementById("hdfsManager");
        const list = document.getElementById("hdfsFileList");
        const badge = document.getElementById("hdfsBadge");
        const countEl = document.getElementById("hdfsFileCount");
        const sizeEl = document.getElementById("hdfsTotalSize");

        // Always show manager
        manager.style.display = "block";

        // Update stats
        countEl.textContent = `${stats.total_files || 0} files`;
        sizeEl.textContent = stats.total_size_display || "0 B";

        // Update badge
        if (stats.storage_backend && stats.storage_backend.includes("HDFS")) {
            badge.textContent = "HDFS Live";
            badge.classList.add("hdfs-live");
        } else {
            badge.textContent = "Local";
            badge.classList.remove("hdfs-live");
        }

        // Render file cards
        if (files.length === 0) {
            list.innerHTML = '<div class="hdfs-empty">No files uploaded yet. Upload a CSV to get started.</div>';
            return;
        }

        list.innerHTML = files.map(f => {
            const date = new Date(f.uploaded_at).toLocaleString();
            return `
                <div class="hdfs-file-card" data-id="${f.file_id}">
                    <div class="hdfs-file-info">
                        <div class="hdfs-file-name">${f.filename}</div>
                        <div class="hdfs-file-meta">
                            <span>${f.size_display}</span>
                            <span>·</span>
                            <span>${(f.row_count || 0).toLocaleString()} rows</span>
                            <span>·</span>
                            <span>${date}</span>
                            <span>·</span>
                            <span style="color:${f.storage === 'hdfs' ? 'var(--accent-1)' : 'var(--accent-2)'}">${f.storage === 'hdfs' ? '⬡ HDFS' : '📁 Local'}</span>
                        </div>
                    </div>
                    <div class="hdfs-file-actions">
                        <button class="btn-hdfs btn-analyze" onclick="analyzeHdfsFile('${f.file_id}', '${f.filename}')">▶ Analyze</button>
                        <button class="btn-hdfs btn-delete" onclick="deleteHdfsFile('${f.file_id}', '${f.filename}')">✕</button>
                    </div>
                </div>
            `;
        }).join("");
    } catch (err) {
        console.error("Failed to load HDFS files:", err);
    }
}

async function analyzeHdfsFile(fileId, filename) {
    showProcessing(`Loading ${filename} from HDFS...`);
    try {
        const res = await apiFetch(`/api/files/${fileId}/analyze`, { method: "POST" });
        const data = await res.json();
        if (!res.ok) throw new Error(data.error || "Analysis failed");

        $processingText.textContent = `Found ${data.fraud_count} fraudulent transactions (${data.fraud_rate}%)`;
        await loadResults(data.job_id);
        await refreshJobList();
    } catch (err) {
        hideProcessing();
        alert("Error: " + err.message);
    }
}

async function deleteHdfsFile(fileId, filename) {
    if (!confirm(`Delete ${filename} from HDFS?`)) return;
    try {
        await apiFetch(`/api/files/${fileId}`, { method: "DELETE" });
        loadHdfsFiles();
        refreshJobList();
    } catch (err) {
        alert("Error: " + err.message);
    }
}

// Load HDFS files on page load
loadHdfsFiles();

async function handleJobChange() {
    const id = $jobSelector.value;
    if (id && id !== currentJobId) {
        showProcessing("Loading batch...");
        await loadResults(id);
    }
}

// ─── Render Dashboard ───
function renderDashboard(analytics) {
    const s = analytics.summary;
    const c = analytics.confusion;

    // Summary cards
    animateValue("valTotal", s.total_transactions);
    animateValue("valFraud", s.fraud_count);
    document.getElementById("valRate").textContent = s.fraud_rate.toFixed(1) + "%";
    document.getElementById("valAmount").textContent = "$" + formatNumber(s.fraud_amount);

    // Show AI model indicator if using AI
    if (analytics.using_ai_model) {
        const tag = document.getElementById("aiStatusTag");
        tag.textContent = "AI Active ✨";
        tag.className = "ai-status-tag trained";
        document.getElementById("aiDesc").textContent = "AI model is powering predictions for this analysis.";
    }

    // Model performance
    setPerf("Precision", c.precision);
    setPerf("Recall", c.recall);
    setPerf("F1", c.f1);
    setPerf("Accuracy", c.accuracy);

    // Confusion matrix
    document.getElementById("cmTP").textContent = c.tp;
    document.getElementById("cmFP").textContent = c.fp;
    document.getElementById("cmFN").textContent = c.fn;
    document.getElementById("cmTN").textContent = c.tn;

    // Charts
    renderDonut(analytics.summary);
    renderRadar(analytics.risk_factors);
    renderScoreDist(analytics.score_distribution);
    renderMCC(analytics.fraud_by_mcc);
    renderCountry(analytics.fraud_by_country);
    renderAmount(analytics.fraud_by_amount);
    renderChannel(analytics.fraud_by_channel);
    renderHourly(analytics.hourly);

    // Load AI model info
    loadModelInfo();
}

function setPerf(name, value) {
    document.getElementById("val" + name).textContent = (value * 100).toFixed(1) + "%";
    const bar = document.getElementById("bar" + name);
    setTimeout(() => { bar.style.width = (value * 100) + "%"; }, 100);
}

// ─── Chart Renderers ───

const COLORS = {
    purple: "#6c63ff",
    green: "#06d6a0",
    red: "#ff6b6b",
    yellow: "#ffd93d",
    teal: "#4ecdc4",
    orange: "#ff8e53",
    pink: "#f472b6",
    blue: "#60a5fa",
};

function destroyChart(id) {
    if (charts[id]) { charts[id].destroy(); }
}

function renderDonut(summary) {
    destroyChart("chartDonut");
    charts.chartDonut = new Chart(document.getElementById("chartDonut"), {
        type: "doughnut",
        data: {
            labels: ["Legitimate", "Fraudulent"],
            datasets: [{
                data: [summary.legit_count, summary.fraud_count],
                backgroundColor: [COLORS.green, COLORS.red],
                borderWidth: 0,
                hoverOffset: 8,
            }],
        },
        options: {
            responsive: true, maintainAspectRatio: false,
            cutout: "68%",
            plugins: {
                legend: { position: "bottom" },
                tooltip: {
                    callbacks: {
                        label: ctx => `${ctx.label}: ${ctx.raw} (${(ctx.raw / (summary.total_transactions || 1) * 100).toFixed(1)}%)`
                    }
                }
            },
        },
    });
}

function renderRadar(riskFactors) {
    destroyChart("chartRadar");
    const labels = ["High-Risk MCC", "Cross-Border", "Night Time", "Card Burst", "High Amount"];
    const vals = [
        riskFactors.high_risk_mcc || 0,
        riskFactors.cross_border || 0,
        riskFactors.night_time || 0,
        riskFactors.burst || 0,
        riskFactors.high_amount || 0,
    ];
    charts.chartRadar = new Chart(document.getElementById("chartRadar"), {
        type: "radar",
        data: {
            labels: labels,
            datasets: [{
                label: "Occurrences",
                data: vals,
                backgroundColor: "rgba(108, 99, 255, 0.15)",
                borderColor: COLORS.purple,
                borderWidth: 2,
                pointBackgroundColor: COLORS.purple,
                pointRadius: 4,
            }],
        },
        options: {
            responsive: true, maintainAspectRatio: false,
            plugins: { legend: { display: false } },
            scales: {
                r: {
                    beginAtZero: true,
                    grid: { color: "rgba(108, 99, 255, 0.08)" },
                    angleLines: { color: "rgba(108, 99, 255, 0.08)" },
                    ticks: { display: false },
                }
            },
        },
    });
}

function renderScoreDist(distribution) {
    destroyChart("chartScoreDist");
    charts.chartScoreDist = new Chart(document.getElementById("chartScoreDist"), {
        type: "bar",
        data: {
            labels: distribution.map(d => d.range),
            datasets: [{
                label: "Transactions",
                data: distribution.map(d => d.count),
                backgroundColor: distribution.map((_, i) => {
                    const ratio = i / 9;
                    return `rgba(${Math.round(255 * ratio)}, ${Math.round(107 + 100 * (1 - ratio))}, ${Math.round(107 + 148 * (1 - ratio))}, 0.7)`;
                }),
                borderRadius: 4,
                borderSkipped: false,
            }],
        },
        options: {
            responsive: true, maintainAspectRatio: false,
            plugins: { legend: { display: false } },
            scales: {
                x: { grid: { display: false }, ticks: { font: { size: 10 } } },
                y: { beginAtZero: true, grid: { color: "rgba(255,255,255,0.04)" } },
            },
        },
    });
}

function renderMCC(mccData) {
    destroyChart("chartMCC");
    const top = mccData.slice(0, 12);
    charts.chartMCC = new Chart(document.getElementById("chartMCC"), {
        type: "bar",
        data: {
            labels: top.map(d => d.label || d.mcc),
            datasets: [
                {
                    label: "Fraud Rate %",
                    data: top.map(d => d.fraud_rate),
                    backgroundColor: COLORS.red + "aa",
                    borderRadius: 4,
                    borderSkipped: false,
                },
                {
                    label: "Total Txns",
                    data: top.map(d => d.total),
                    backgroundColor: COLORS.purple + "55",
                    borderRadius: 4,
                    borderSkipped: false,
                },
            ],
        },
        options: {
            indexAxis: "y",
            responsive: true, maintainAspectRatio: false,
            plugins: { legend: { position: "top" } },
            scales: {
                x: { beginAtZero: true, grid: { color: "rgba(255,255,255,0.04)" } },
                y: { grid: { display: false }, ticks: { font: { size: 10 } } },
            },
        },
    });
}

function renderCountry(countryData) {
    destroyChart("chartCountry");
    const top = countryData.slice(0, 15);
    charts.chartCountry = new Chart(document.getElementById("chartCountry"), {
        type: "bar",
        data: {
            labels: top.map(d => d.country),
            datasets: [{
                label: "Fraud Rate %",
                data: top.map(d => d.fraud_rate),
                backgroundColor: top.map((_, i) => [COLORS.red, COLORS.orange, COLORS.yellow, COLORS.teal, COLORS.purple, COLORS.green, COLORS.blue, COLORS.pink][i % 8] + "bb"),
                borderRadius: 4,
                borderSkipped: false,
            }],
        },
        options: {
            responsive: true, maintainAspectRatio: false,
            plugins: { legend: { display: false } },
            scales: {
                x: { grid: { display: false } },
                y: { beginAtZero: true, grid: { color: "rgba(255,255,255,0.04)" }, ticks: { callback: v => v + "%" } },
            },
        },
    });
}

function renderAmount(amountData) {
    destroyChart("chartAmount");
    charts.chartAmount = new Chart(document.getElementById("chartAmount"), {
        type: "bar",
        data: {
            labels: amountData.map(d => d.bucket),
            datasets: [
                {
                    label: "Fraud",
                    data: amountData.map(d => d.fraud),
                    backgroundColor: COLORS.red + "bb",
                    borderRadius: 4,
                    borderSkipped: false,
                },
                {
                    label: "Legit",
                    data: amountData.map(d => d.total - d.fraud),
                    backgroundColor: COLORS.green + "55",
                    borderRadius: 4,
                    borderSkipped: false,
                },
            ],
        },
        options: {
            responsive: true, maintainAspectRatio: false,
            plugins: { legend: { position: "top" } },
            scales: {
                x: { stacked: true, grid: { display: false } },
                y: { stacked: true, beginAtZero: true, grid: { color: "rgba(255,255,255,0.04)" } },
            },
        },
    });
}

function renderChannel(channelData) {
    destroyChart("chartChannel");
    const colors = [COLORS.purple, COLORS.green, COLORS.red, COLORS.yellow, COLORS.teal, COLORS.orange, COLORS.pink];
    charts.chartChannel = new Chart(document.getElementById("chartChannel"), {
        type: "doughnut",
        data: {
            labels: channelData.map(d => d.channel),
            datasets: [{
                data: channelData.map(d => d.total),
                backgroundColor: channelData.map((_, i) => colors[i % colors.length] + "cc"),
                borderWidth: 0,
                hoverOffset: 6,
            }],
        },
        options: {
            responsive: true, maintainAspectRatio: false,
            cutout: "55%",
            plugins: { legend: { position: "bottom", labels: { font: { size: 10 } } } },
        },
    });
}

function renderHourly(hourlyData) {
    destroyChart("chartHourly");
    charts.chartHourly = new Chart(document.getElementById("chartHourly"), {
        type: "line",
        data: {
            labels: hourlyData.map(d => d.hour + ":00"),
            datasets: [
                {
                    label: "Total",
                    data: hourlyData.map(d => d.total),
                    borderColor: COLORS.purple,
                    backgroundColor: COLORS.purple + "15",
                    fill: true,
                    tension: 0.4,
                    pointRadius: 2,
                    borderWidth: 2,
                },
                {
                    label: "Fraud",
                    data: hourlyData.map(d => d.fraud),
                    borderColor: COLORS.red,
                    backgroundColor: COLORS.red + "10",
                    fill: true,
                    tension: 0.4,
                    pointRadius: 2,
                    borderWidth: 2,
                },
            ],
        },
        options: {
            responsive: true, maintainAspectRatio: false,
            plugins: { legend: { position: "top" } },
            scales: {
                x: { grid: { display: false }, ticks: { font: { size: 9 }, maxRotation: 45 } },
                y: { beginAtZero: true, grid: { color: "rgba(255,255,255,0.04)" } },
            },
        },
    });
}

// ─── Transactions Table ───
function applyFilters() {
    const filter = $tableFilter.value;
    const search = $tableSearch.value.toLowerCase().trim();

    filteredTransactions = allTransactions.filter(t => {
        if (filter === "fraud" && t.truth_fraud !== 1) return false;
        if (filter === "review" && t.decision !== "REVIEW") return false;
        if (filter === "ok" && t.decision !== "OK") return false;
        if (search) {
            const haystack = [
                t.token, t.card_id, t.country_code, t.mcc, t.payment_channel, t.merchant_id,
                ...(t.risk_factors || []),
            ].join(" ").toLowerCase();
            if (!haystack.includes(search)) return false;
        }
        return true;
    });

    // Sort
    filteredTransactions.sort((a, b) => {
        const va = a[sortField] ?? 0;
        const vb = b[sortField] ?? 0;
        return sortAsc ? (va > vb ? 1 : -1) : (va < vb ? 1 : -1);
    });

    currentPage = 1;
    renderTable();
}

function renderTable() {
    const start = (currentPage - 1) * PAGE_SIZE;
    const end = start + PAGE_SIZE;
    const page = filteredTransactions.slice(start, end);
    const totalPages = Math.ceil(filteredTransactions.length / PAGE_SIZE) || 1;

    $tableBody.innerHTML = page.map(t => {
        const isFraud = t.truth_fraud === 1;
        const statusClass = isFraud ? "badge-fraud" : "badge-ok";
        const statusText = isFraud ? "🚨 Fraud" : "✅ OK";
        const decisionClass = t.decision === "REVIEW" ? "badge-review" : "badge-ok";
        const riskTags = (t.risk_factors || []).map(r => `<span class="risk-tag">${r}</span>`).join("");

        return `<tr>
            <td><span class="status-badge ${statusClass}">${statusText}</span></td>
            <td>$${formatNumber(t.amount)}</td>
            <td>${t.mcc}</td>
            <td>${t.country_code}</td>
            <td>${t.payment_channel}</td>
            <td title="${t.card_id}">${(t.card_id || "").substring(0, 12)}</td>
            <td><strong style="color:${scoreColor(t.truth_score_prob)}">${(t.truth_score_prob * 100).toFixed(1)}%</strong></td>
            <td><span class="status-badge ${decisionClass}">${t.decision}</span></td>
            <td>${riskTags || "—"}</td>
        </tr>`;
    }).join("");

    $pageInfo.textContent = `Page ${currentPage} of ${totalPages} (${filteredTransactions.length} results)`;
    $prevPage.disabled = currentPage <= 1;
    $nextPage.disabled = currentPage >= totalPages;
}

function changePage(delta) {
    const totalPages = Math.ceil(filteredTransactions.length / PAGE_SIZE) || 1;
    currentPage = Math.max(1, Math.min(currentPage + delta, totalPages));
    renderTable();
}

// ─── Helpers ───
function showProcessing(text) {
    $processingText.textContent = text || "Processing...";
    $processing.classList.add("active");
}

function hideProcessing() {
    setTimeout(() => $processing.classList.remove("active"), 400);
}

function formatNumber(n) {
    if (n === undefined || n === null) return "0";
    return Number(n).toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
}

function scoreColor(prob) {
    if (prob >= 0.7) return COLORS.red;
    if (prob >= 0.4) return COLORS.yellow;
    return COLORS.green;
}

function animateValue(elementId, target) {
    const el = document.getElementById(elementId);
    const duration = 600;
    const start = performance.now();
    const initial = 0;

    function step(now) {
        const progress = Math.min((now - start) / duration, 1);
        const eased = 1 - Math.pow(1 - progress, 3);
        el.textContent = Math.round(initial + (target - initial) * eased).toLocaleString();
        if (progress < 1) requestAnimationFrame(step);
    }
    requestAnimationFrame(step);
}

// ─── AI Model Training ───

async function trainModel() {
    const btn = document.getElementById("trainBtn");
    const tag = document.getElementById("aiStatusTag");
    const hint = document.getElementById("aiHint");

    btn.disabled = true;
    btn.textContent = "⏳ Training...";
    tag.textContent = "Training...";
    tag.className = "ai-status-tag training";
    hint.textContent = "Training Random Forest model — this may take a moment...";

    try {
        const res = await fetch("/api/train", { method: "POST" });
        const data = await res.json();

        if (!res.ok || data.error) {
            throw new Error(data.error || "Training failed");
        }

        // Update UI with training results
        updateAIStatus(data);

        // If we have a current job, re-analyze with AI model
        if (currentJobId) {
            hint.textContent = "✅ Model trained! Re-analyzing with AI model...";
            showProcessing("Re-analyzing with AI model...");
            await loadResults(currentJobId);
        }

    } catch (err) {
        tag.textContent = "Error";
        tag.className = "ai-status-tag not-trained";
        hint.textContent = "❌ " + err.message;
        console.error("Training error:", err);
    } finally {
        btn.disabled = false;
        btn.innerHTML = `<svg width="16" height="16" viewBox="0 0 16 16" fill="none"><path d="M8 3V13M3 8H13" stroke="currentColor" stroke-width="2" stroke-linecap="round"/></svg> Train AI Model`;
    }
}

async function loadModelInfo() {
    try {
        const res = await fetch("/api/model-info");
        const data = await res.json();

        if (data.status === "trained") {
            updateAIStatus(data);
        }
    } catch (err) {
        console.error("Failed to load model info:", err);
    }
}

function updateAIStatus(info) {
    const tag = document.getElementById("aiStatusTag");
    const desc = document.getElementById("aiDesc");
    const metrics = document.getElementById("aiMetrics");
    const chartCard = document.getElementById("aiChartCard");

    tag.textContent = "Trained ✓";
    tag.className = "ai-status-tag trained";

    const m = info.metrics || {};
    desc.textContent = `Random Forest (${info.n_estimators || 100} trees) · Trained on ${(info.training_samples || 0).toLocaleString()} samples · ${(info.fraud_ratio || 0).toFixed(2)}% fraud rate`;

    // Show metrics
    metrics.style.display = "grid";
    document.getElementById("aiAUC").textContent = (m.roc_auc || 0).toFixed(4);
    document.getElementById("aiPrecision").textContent = ((m.precision || 0) * 100).toFixed(1) + "%";
    document.getElementById("aiRecall").textContent = ((m.recall || 0) * 100).toFixed(1) + "%";
    document.getElementById("aiF1").textContent = ((m.f1 || 0) * 100).toFixed(1) + "%";
    document.getElementById("aiTrainSize").textContent = (info.training_samples || 0).toLocaleString();

    document.getElementById("aiHint").textContent = `Trained at ${new Date(info.trained_at || Date.now()).toLocaleString()}`;

    // Render feature importance chart
    if (info.feature_importance && info.feature_importance.length > 0) {
        chartCard.style.display = "block";
        renderFeatureImportance(info.feature_importance);
    }
}

function renderFeatureImportance(features) {
    destroyChart("chartFeatureImportance");
    const top = features.slice(0, 15);

    charts.chartFeatureImportance = new Chart(document.getElementById("chartFeatureImportance"), {
        type: "bar",
        data: {
            labels: top.map(f => f.feature),
            datasets: [{
                label: "Importance",
                data: top.map(f => f.importance),
                backgroundColor: top.map((_, i) => {
                    const ratio = i / (top.length - 1 || 1);
                    const r = Math.round(108 + (255 - 108) * ratio);
                    const g = Math.round(99 + (107 - 99) * ratio);
                    const b = Math.round(255 + (107 - 255) * ratio);
                    return `rgba(${r}, ${g}, ${b}, 0.8)`;
                }),
                borderRadius: 4,
                borderSkipped: false,
            }],
        },
        options: {
            indexAxis: "y",
            responsive: true,
            maintainAspectRatio: false,
            plugins: {
                legend: { display: false },
                tooltip: {
                    callbacks: {
                        label: ctx => `Importance: ${(ctx.raw * 100).toFixed(2)}%`,
                    },
                },
            },
            scales: {
                x: {
                    beginAtZero: true,
                    grid: { color: "rgba(255,255,255,0.04)" },
                    ticks: { callback: v => (v * 100).toFixed(0) + "%" },
                },
                y: {
                    grid: { display: false },
                    ticks: { font: { size: 11, weight: 500 } },
                },
            },
        },
    });
}

