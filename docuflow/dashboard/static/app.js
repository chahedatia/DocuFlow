/**
 * CaptureFlow Frontend - Logique Client Temps Réel (SSE + REST) & Import Local.
 * Permet l'import direct de fichiers depuis l'ordinateur, le glisser-déposer,
 * la navigation et la surveillance des flux concurrents.
 */

let eventSource = null;
let currentDocuments = [];
let activeTab = "documents";
let currentViewMode = "grid";
let currentLockState = true;
let alertCount = 0;
let stagedFileContent = "";
let stagedFileBase64 = "";
let stagedFileSizeKb = 12;

document.addEventListener("DOMContentLoaded", () => {
    initSSE();
    fetchStatus();
    setInterval(fetchStatus, 2500);
});

/**
 * Navigation par onglets (Sidebar).
 */
function switchTab(tabName) {
    activeTab = tabName;
    document.querySelectorAll(".sidebar-nav .nav-item").forEach(btn => {
        btn.classList.toggle("active", btn.dataset.tab === tabName);
    });
    document.querySelectorAll(".tab-view").forEach(view => {
        view.classList.toggle("active", view.id === `view-${tabName}`);
    });
}

/**
 * Bascule d'affichage Grille / Liste.
 */
function setViewMode(mode) {
    currentViewMode = mode;
    document.getElementById("btnViewGrid").classList.toggle("active", mode === "grid");
    document.getElementById("btnViewList").classList.toggle("active", mode === "list");
    const gridElem = document.getElementById("documentsGrid");
    gridElem.classList.toggle("view-list", mode === "list");
}

/**
 * Initialisation Server-Sent Events (SSE).
 */
function initSSE() {
    if (eventSource) eventSource.close();
    eventSource = new EventSource("/api/events");

    eventSource.onmessage = (event) => {
        try {
            const parsed = JSON.parse(event.data);
            handleIncomingEvent(parsed);
        } catch (e) {
            console.error("Erreur décodage SSE :", e);
        }
    };
}

/**
 * Traitement des événements reçus du backend.
 */
function handleIncomingEvent(evt) {
    appendLogStream(evt.type, evt.data, evt.timestamp);

    if (evt.type === "METRICS_TICK" || evt.type === "STATUS_UPDATE") {
        updateTelemetryBar(evt.data.metrics);
        updateDashboardKPIs(evt.data.metrics);
        if (evt.data.workers) updateWorkersTable(evt.data.workers);
        if (evt.data.documents) {
            currentDocuments = evt.data.documents;
            renderDocumentsGrid(currentDocuments);
        }
    } else if (evt.type === "DOC_INDEXED" || evt.type === "DOC_INGESTED") {
        fetchStatus();
    } else if (evt.type === "WORKER_CRASHED") {
        alertCount++;
        updateAlertsBadge();
        addAlertCard("CRASH", `Worker #${evt.data.worker_id} (PID ${evt.data.pid}) arrêté brutalement (Exitcode ${evt.data.exitcode}) !`);
        fetchStatus();
    } else if (evt.type === "WORKER_RESURRECTED") {
        addAlertCard("RÉSURRECTION", `Worker #${evt.data.worker_id} réanimé par le superviseur (Nouveau PID ${evt.data.new_pid}).`);
        fetchStatus();
    } else if (evt.type === "LOCK_TOGGLED") {
        updateLockUI(evt.data.lock_enabled);
    }
}

/**
 * Récupération périodique de l'état complet.
 */
async function fetchStatus() {
    try {
        const res = await fetch("/api/status");
        if (!res.ok) return;
        const data = await res.json();

        updateTelemetryBar(data.metrics);
        updateDashboardKPIs(data.metrics);
        if (data.workers) updateWorkersTable(data.workers);
        if (data.documents) {
            currentDocuments = data.documents;
            renderDocumentsGrid(currentDocuments);
        }
        if (data.channels) {
            if (document.getElementById("countTcp")) document.getElementById("countTcp").innerText = data.channels.tcp_pct + "%";
            if (document.getElementById("countDossier")) document.getElementById("countDossier").innerText = data.channels.dossier_pct + "%";
            if (document.getElementById("countUdp")) document.getElementById("countUdp").innerText = data.channels.udp_pct + "%";
        }
        if (data.index_stats) {
            updateLockUI(data.index_stats.lock_enabled, data.index_stats.race_condition_gap);
        }
    } catch (e) {
        console.warn("Erreur fetchStatus:", e);
    }
}

/**
 * Met à jour la sous-barre d'état.
 */
function updateTelemetryBar(metrics) {
    if (!metrics) return;

    document.getElementById("txtActiveWorkers").innerText = `${metrics.active_workers} workers actifs`;
    document.getElementById("txtQueuePending").innerText = `File d'attente : ${metrics.queue_pending} doc(s)`;
    document.getElementById("txtThroughput").innerText = `${metrics.throughput_docs_sec} docs/s`;

    const crashedIndicator = document.getElementById("indicatorCrashed");
    if (metrics.crashed_workers > 0) {
        crashedIndicator.style.display = "flex";
        document.getElementById("txtCrashedWorkers").innerText = `${metrics.crashed_workers} en panne, relance...`;
    } else {
        crashedIndicator.style.display = "none";
    }
}

/**
 * Met à jour les compteurs du tableau de bord.
 */
function updateDashboardKPIs(metrics) {
    if (!metrics) return;
    document.getElementById("kpiTotalIngested").innerText = metrics.total_ingested;
    document.getElementById("kpiTotalProcessed").innerText = metrics.total_processed;
    document.getElementById("kpiQueueSize").innerText = metrics.queue_pending;

    const gap = metrics.race_condition_gap || 0;
    const gapElem = document.getElementById("kpiRaceGap");
    const gapText = document.getElementById("kpiRaceText");
    gapElem.innerText = gap;

    if (gap > 0) {
        gapElem.className = "kpi-val text-danger";
        gapText.innerText = `⚠️ ${gap} pertes (Race Condition détectée !)`;
    } else {
        gapElem.className = "kpi-val text-success";
        gapText.innerText = "Synchronisation parfaite";
    }
}

/**
 * Rendu des cartes de documents dans la grille.
 */
function renderDocumentsGrid(docs) {
    const grid = document.getElementById("documentsGrid");
    if (!grid) return;

    if (!docs || docs.length === 0) {
        grid.innerHTML = '<div class="empty-state">Aucun document dans le système. Cliquez sur "Importer local" ou "+ Nouveau document" pour en ajouter.</div>';
        return;
    }

    let html = "";
    docs.forEach(doc => {
        let channelClass = "channel-tcp";
        let channelLabel = doc.channel || "TCP";
        if (channelLabel.toLowerCase().includes("dossier")) {
            channelClass = "channel-dossier";
            channelLabel = "Dossier";
        } else if (channelLabel.toLowerCase().includes("udp")) {
            channelClass = "channel-udp";
            channelLabel = "UDP";
        }

        let statusClass = "status-traite";
        let statusLabel = "Traité";

        const st = (doc.status || "").toUpperCase();
        if (st === "PROCESSING") {
            statusClass = "status-en-cours";
            statusLabel = "En cours";
        } else if (st === "DUPLICATE") {
            statusClass = "status-doublon";
            statusLabel = "Doublon";
        } else if (st === "QUEUED" || st === "INGESTED") {
            statusClass = "status-en-attente";
            statusLabel = "En attente";
        } else if (st === "FAILED") {
            statusClass = "status-erreur";
            statusLabel = "Erreur";
        }

        let workerMeta = "";
        if (st === "QUEUED" || st === "INGESTED") {
            workerMeta = `File d'attente · ${doc.size_kb || 12} KB`;
        } else if (doc.worker_pid) {
            workerMeta = `Worker-${doc.worker_id} · PID ${doc.worker_pid} · ${doc.size_kb || 6} KB`;
        } else {
            workerMeta = `Worker-${doc.worker_id || 1} · ${doc.size_kb || 6} KB`;
        }

        let tagsHtml = "";
        const keywords = doc.extracted_keywords || [];
        if (keywords.length > 0) {
            tagsHtml = keywords.map(k => `<span class="doc-tag">${k}</span>`).join(" ");
        } else if (doc.client_name) {
            tagsHtml = `<span class="doc-tag">${doc.client_name}</span>`;
        }

        let amountHtml = "";
        if (doc.amount_str) {
            amountHtml = `<div class="doc-amount">${doc.amount_str}</div>`;
        }

        let ocrPreviewHtml = "";
        const confPct = doc.ocr_confidence !== undefined ? Math.round(doc.ocr_confidence * 100) : null;
        if (doc.ocr_text || confPct !== null) {
            const confBadge = confPct !== null ? `${confPct}%` : "--";
            const snippet = (doc.ocr_text || doc.content || "").replace(/\s+/g, ' ').trim();
            const displaySnippet = snippet.length > 90 ? snippet.slice(0, 90) + "..." : (snippet || "Texte en cours d'analyse...");
            ocrPreviewHtml = `
                <div class="ocr-card-preview" title="Texte OCR extrait">
                    <div class="ocr-preview-title">
                        <span>🔍 OCR extrait</span>
                        <span style="color: ${confPct >= 80 ? '#16a34a' : '#d97706'}">Confiance ${confBadge}</span>
                    </div>
                    <div class="ocr-preview-snippet">${displaySnippet}</div>
                </div>
            `;
        }

        const docUniqueId = doc.doc_id || doc.id || "";

        html += `
            <div class="doc-card" onclick="openDocDetailsModal('${docUniqueId}')" title="Cliquer pour afficher les détails et le texte OCR complet">
                <div class="doc-card-top">
                    <span class="badge-channel ${channelClass}">${channelLabel}</span>
                    <span class="badge-status ${statusClass}">${statusLabel}</span>
                </div>
                <div class="doc-skeleton-preview">
                    <div class="sk-line" style="width: 45%;"></div>
                    <div class="sk-line" style="width: 75%;"></div>
                    <div class="sk-line" style="width: 65%;"></div>
                    <div class="sk-line" style="width: 35%;"></div>
                </div>
                <div class="doc-card-body">
                    <div class="doc-filename" title="${doc.filename}">${doc.filename}</div>
                    <div class="doc-meta">${workerMeta}</div>
                    <div class="doc-tags-row">
                        ${tagsHtml}
                    </div>
                    ${amountHtml}
                    ${ocrPreviewHtml}
                </div>
            </div>
        `;
    });

    grid.innerHTML = html;
}

/**
 * Filtrage dynamique lors de la saisie dans la barre de recherche.
 */
function handleSearchInput(e) {
    const q = e.target.value.toLowerCase().trim();
    if (!q) {
        renderDocumentsGrid(currentDocuments);
        return;
    }

    const filtered = currentDocuments.filter(d => {
        const fn = (d.filename || "").toLowerCase();
        const cl = (d.client_name || "").toLowerCase();
        const kw = (d.extracted_keywords || []).join(" ").toLowerCase();
        const ch = (d.channel || "").toLowerCase();
        return fn.includes(q) || cl.includes(q) || kw.includes(q) || ch.includes(q);
    });

    renderDocumentsGrid(filtered);
}

function toggleFilterMenu() {
    const input = document.getElementById("documentSearchInput");
    input.focus();
}

/**
 * TABLE DES WORKERS.
 */
function updateWorkersTable(workers) {
    const tbody = document.getElementById("workersTableBody");
    if (!tbody || !workers) return;

    let html = "";
    workers.forEach(w => {
        let badgeClass = "status-traite";
        if (w.state === "CRASHED") badgeClass = "status-erreur";
        else if (w.state === "BUSY") badgeClass = "status-en-cours";
        else if (w.state === "RESTARTING") badgeClass = "status-doublon";

        html += `
            <tr>
                <td><strong>⚙️ Worker #${w.worker_id}</strong></td>
                <td><code>${w.pid || "---"}</code></td>
                <td><span class="badge-status ${badgeClass}">${w.state}</span></td>
                <td>${w.tasks_completed} docs</td>
                <td><strong style="color: ${w.restarts_count > 0 ? '#dc2626' : 'inherit'}">${w.restarts_count}</strong></td>
                <td>
                    <button class="btn btn-danger-outline" style="padding: 4px 10px; font-size: 11.5px;" onclick="killWorker(${w.worker_id})">
                        💥 Crash Test
                    </button>
                </td>
            </tr>
        `;
    });
    tbody.innerHTML = html;
}

/**
 * VERROU (LABORATOIRE).
 */
function updateLockUI(isLocked, gap = 0) {
    currentLockState = isLocked;
    const btn = document.getElementById("btnLabLock");
    const icon = document.getElementById("labLockIcon");
    const text = document.getElementById("labLockText");
    const gapElem = document.getElementById("labRaceGapVal");

    if (gapElem) gapElem.innerText = gap;

    if (isLocked) {
        btn.classList.remove("unlocked");
        icon.innerText = "🔒";
        text.innerText = "Verrou : ACTIF (Sécurisé)";
    } else {
        btn.classList.add("unlocked");
        icon.innerText = "🔓";
        text.innerText = "Verrou : DÉSACTIVÉ (Race Condition)";
    }
}

async function toggleLock() {
    try {
        const res = await fetch("/api/lock/toggle", { method: "POST" });
        const data = await res.json();
        updateLockUI(data.lock_enabled);
    } catch (e) {
        alert("Erreur toggle verrou: " + e);
    }
}

async function killWorker(workerId) {
    try {
        await fetch("/api/worker/kill", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ worker_id: workerId })
        });
    } catch (e) {
        alert("Erreur crash test: " + e);
    }
}

async function injectBatch(count, crashFirst = false) {
    try {
        await fetch("/api/inject", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ count: count, crash_first: crashFirst })
        });
    } catch (e) {
        alert("Erreur injection: " + e);
    }
}

/* ========================================================================= */
/*  GESTION DE L'IMPORTATION DE FICHIERS LOCAUX (DRAG & DROP + INPUT FILE)  */
/* ========================================================================= */

/**
 * Importation directe via le bouton "📁 Importer local".
 */
async function handleDirectFileUpload(event) {
    const file = event.target.files && event.target.files[0];
    if (!file) return;
    await processAndUploadFile(file);
    event.target.value = ""; // Reset
}

/**
 * Sélection de fichier dans la modale.
 */
function handleModalFileSelect(event) {
    const file = event.target.files && event.target.files[0];
    if (!file) return;
    populateModalWithFile(file);
}

/**
 * Analyse un fichier local et pré-remplit les champs de la modale.
 */
function populateModalWithFile(file) {
    const sizeKb = Math.max(1, Math.round(file.size / 1024));
    stagedFileSizeKb = sizeKb;

    // Mise à jour de la pastille de prévisualisation
    document.getElementById("modalSelectedName").innerText = file.name;
    document.getElementById("modalSelectedSize").innerText = `(${sizeKb} KB)`;
    document.getElementById("modalFilePill").style.display = "inline-flex";

    // Pré-remplissage du nom de fichier
    document.getElementById("docInputFilename").value = file.name;

    // Déduction intelligente du client
    const lowerName = file.name.toLowerCase();
    let clientGuess = "Entreprise";
    if (lowerName.includes("peugeot")) clientGuess = "Peugeot";
    else if (lowerName.includes("renault")) clientGuess = "Renault";
    else if (lowerName.includes("citroen")) clientGuess = "Citroën";
    else if (lowerName.includes("ahmed")) clientGuess = "Ahmed";
    else if (lowerName.includes("total")) clientGuess = "TotalEnergies";
    else if (lowerName.includes("sanofi")) clientGuess = "Sanofi";
    document.getElementById("docInputClient").value = clientGuess;

    // Déduction du type de document
    if (lowerName.includes("facture")) document.getElementById("docInputType").value = "facture";
    else if (lowerName.includes("contrat")) document.getElementById("docInputType").value = "contrat";
    else if (lowerName.includes("ticket")) document.getElementById("docInputType").value = "ticket";
    else if (lowerName.includes("courrier")) document.getElementById("docInputType").value = "courrier";

    // Lecture du contenu texte ou binaire (Base64)
    stagedFileBase64 = "";
    const base64Reader = new FileReader();
    base64Reader.onload = (e) => {
        const dataUrl = e.target.result || "";
        stagedFileBase64 = dataUrl.includes(",") ? dataUrl.split(",")[1] : "";
    };
    base64Reader.readAsDataURL(file);

    const reader = new FileReader();
    reader.onload = (e) => {
        stagedFileContent = e.target.result || "";
        document.getElementById("docInputContent").value = stagedFileContent.slice(0, 500);
    };
    // Tente de lire comme texte
    if (file.type.startsWith("text/") || file.name.endsWith(".txt") || file.name.endsWith(".json") || file.name.endsWith(".csv")) {
        reader.readAsText(file);
    } else {
        // Fichier binaire (PDF, image)
        stagedFileContent = `Fichier binaire ${file.name} (${sizeKb} KB). Numérisation OCR en cours d'exécution.`;
        document.getElementById("docInputContent").value = stagedFileContent;
    }
}

/**
 * Envoi direct d'un fichier sélectionné vers le pipeline.
 */
async function processAndUploadFile(file) {
    const sizeKb = Math.max(1, Math.round(file.size / 1024));
    const lowerName = file.name.toLowerCase();

    let clientGuess = "Client";
    if (lowerName.includes("peugeot")) clientGuess = "Peugeot";
    else if (lowerName.includes("renault")) clientGuess = "Renault";
    else if (lowerName.includes("citroen")) clientGuess = "Citroën";
    else if (lowerName.includes("ahmed")) clientGuess = "Ahmed";

    let docType = "standard";
    if (lowerName.includes("facture")) docType = "facture";
    else if (lowerName.includes("contrat")) docType = "contrat";
    else if (lowerName.includes("ticket")) docType = "ticket";

    const reader = new FileReader();
    reader.onload = async (e) => {
        const dataUrl = e.target.result || "";
        const base64Data = dataUrl.includes(",") ? dataUrl.split(",")[1] : "";

        const payload = {
            filename: file.name,
            client_name: clientGuess,
            doc_type: docType,
            channel: "Dossier",
            size_kb: sizeKb,
            content: `Fichier ${file.name} importé depuis le poste client (${sizeKb} KB).`,
            file_base64: base64Data,
            amount_str: docType === "facture" ? `${Math.floor(Math.random() * 800 + 100)},00 €` : null,
            should_crash: lowerName.includes("crash") || lowerName.includes("poison"),
        };

        try {
            const res = await fetch("/api/documents/upload", {
                method: "POST",
                headers: { "Content-Type": "application/json" },
                body: JSON.stringify(payload)
            });
            const data = await res.json();
            console.log("Upload réussi:", data);
            fetchStatus();
        } catch (err) {
            alert("Erreur lors de l'import: " + err);
        }
    };

    reader.readAsDataURL(file);
}

/* --- Drag and drop dans la modale --- */
function handleModalDragOver(e) {
    e.preventDefault();
    document.getElementById("modalDropZone").classList.add("dragover");
}

function handleModalDragLeave(e) {
    e.preventDefault();
    document.getElementById("modalDropZone").classList.remove("dragover");
}

function handleModalDrop(e) {
    e.preventDefault();
    document.getElementById("modalDropZone").classList.remove("dragover");
    const file = e.dataTransfer.files && e.dataTransfer.files[0];
    if (file) populateModalWithFile(file);
}

/* --- Drag and drop global (sur toute la fenêtre) --- */
let globalDragCounter = 0;

function handleGlobalDragOver(e) {
    e.preventDefault();
    globalDragCounter++;
    document.getElementById("globalDropOverlay").classList.add("active");
}

function handleGlobalDragLeave(e) {
    e.preventDefault();
    globalDragCounter--;
    if (globalDragCounter <= 0) {
        document.getElementById("globalDropOverlay").classList.remove("active");
        globalDragCounter = 0;
    }
}

function handleGlobalDrop(e) {
    e.preventDefault();
    globalDragCounter = 0;
    document.getElementById("globalDropOverlay").classList.remove("active");

    const file = e.dataTransfer.files && e.dataTransfer.files[0];
    if (file) {
        processAndUploadFile(file);
    }
}

/**
 * Modal Nouveau Document.
 */
function openNewDocumentModal() {
    document.getElementById("newDocModal").classList.add("active");
}

function closeNewDocumentModal() {
    document.getElementById("newDocModal").classList.remove("active");
}

async function handleNewDocumentSubmit(e) {
    e.preventDefault();
    const payload = {
        filename: document.getElementById("docInputFilename").value,
        client_name: document.getElementById("docInputClient").value,
        channel: document.getElementById("docInputChannel").value,
        doc_type: document.getElementById("docInputType").value,
        amount_str: document.getElementById("docInputAmount").value || null,
        size_kb: stagedFileSizeKb || 12,
        content: document.getElementById("docInputContent").value || stagedFileContent || "Contenu du document",
        file_base64: stagedFileBase64 || null,
        should_crash: document.getElementById("docInputCrash").checked,
    };

    try {
        await fetch("/api/documents/new", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify(payload)
        });
        closeNewDocumentModal();
        e.target.reset();
        document.getElementById("modalFilePill").style.display = "none";
        stagedFileContent = "";
        stagedFileBase64 = "";
        fetchStatus();
    } catch (err) {
        alert("Erreur création document : " + err);
    }
}

/**
 * Alertes.
 */
function addAlertCard(type, message) {
    const list = document.getElementById("alertsList");
    if (!list) return;

    const empty = list.querySelector(".empty-state");
    if (empty) list.innerHTML = "";

    const card = document.createElement("div");
    card.className = "lab-card";
    card.style.borderLeft = type === "CRASH" ? "4px solid #dc2626" : "4px solid #2563eb";
    card.innerHTML = `
        <div style="display: flex; justify-content: space-between; font-size: 12px; color: #6b7280;">
            <strong style="color: ${type === 'CRASH' ? '#dc2626' : '#2563eb'}">[${type}]</strong>
            <span>${new Date().toLocaleTimeString()}</span>
        </div>
        <div style="font-size: 13.5px; font-weight: 600;">${message}</div>
    `;
    list.insertBefore(card, list.firstChild);
}

function updateAlertsBadge() {
    const badge = document.getElementById("alertsCount");
    if (badge && alertCount > 0) {
        badge.innerText = alertCount;
        badge.style.display = "inline-block";
    }
}

/**
 * Stream de journalisation (Vue Journal).
 */
function appendLogStream(type, data, timestamp) {
    const box = document.getElementById("logStreamBox");
    if (!box) return;

    const timeStr = timestamp ? new Date(timestamp * 1000).toLocaleTimeString() : new Date().toLocaleTimeString();
    const line = document.createElement("div");
    line.className = "log-line";
    line.innerHTML = `<span style="color: #64748b;">${timeStr}</span> <strong style="color: #38bdf8;">[${type}]</strong> ${JSON.stringify(data)}`;
    box.insertBefore(line, box.firstChild);

    if (box.children.length > 100) box.removeChild(box.lastChild);
}

/**
 * MODAL DE CONSULTATION DU DOCUMENT ET DE L'OCR.
 */
function openDocDetailsModal(docId) {
    const doc = currentDocuments.find(d => (d.id === docId || d.doc_id === docId));
    if (!doc) {
        console.warn("Document introuvable :", docId);
        return;
    }

    document.getElementById("modalDocTitle").innerText = doc.filename || "Document";
    const dateStr = doc.processed_at ? new Date(doc.processed_at * 1000).toLocaleString() : new Date().toLocaleString();
    document.getElementById("modalDocSubtitle").innerText = `ID: ${doc.doc_id || doc.id} · Source: ${doc.channel || 'Dossier'} · Traité le: ${dateStr}`;

    const confVal = doc.ocr_confidence !== undefined ? Math.round(doc.ocr_confidence * 100) : 100;
    const keywords = (doc.extracted_keywords || []).map(k => `<span class="doc-tag">${k}</span>`).join(" ") || "<em>Aucun mot-clé</em>";
    const ocrTextFull = doc.ocr_text || doc.content || "Aucun texte extrait pour ce document.";

    const contentHtml = `
        <div class="details-grid-meta">
            <div class="meta-item">
                <strong>Statut du document</strong>
                <span class="badge-status status-${(doc.status || 'traite').toLowerCase()}">${doc.status || 'Traité'}</span>
            </div>
            <div class="meta-item">
                <strong>Supervision Multiprocessing</strong>
                Worker-${doc.worker_id ?? 0} (PID ${doc.worker_pid || '---'}) · ${doc.execution_time_ms || 0.5} ms
            </div>
            <div class="meta-item">
                <strong>Client & Catégorie</strong>
                ${doc.client_name || 'Générique'} · ${doc.doc_type || 'standard'} (${doc.size_kb || 12} KB)
            </div>
            <div class="meta-item">
                <strong>Précision OCR Tesseract</strong>
                <span class="ocr-badge" style="background: ${confVal >= 75 ? '#dcfce7' : '#fef3c7'}; color: ${confVal >= 75 ? '#166534' : '#b45309'}">
                    🎯 ${confVal}% de confiance
                </span>
            </div>
            <div class="meta-item" style="grid-column: span 2;">
                <strong>Empreinte SHA-256 (Intégrité & Déduplication)</strong>
                <code style="word-break: break-all; font-size: 11px;">${doc.checksum_sha256 || '---'}</code>
            </div>
            <div class="meta-item" style="grid-column: span 2;">
                <strong>Mots-clés extraits (Indexation NLP)</strong>
                <div style="margin-top: 4px;">${keywords}</div>
            </div>
        </div>

        <div style="margin-top: 14px;">
            <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 6px;">
                <label style="font-weight: 700; font-size: 13px; color: #1e293b;">📄 Résultat complet de l'OCR</label>
                <button type="button" class="btn btn-outline" style="padding: 3px 10px; font-size: 11.5px;" onclick="copyOcrText()">📋 Copier le texte</button>
            </div>
            <div class="ocr-box" id="ocrFullBox">${ocrTextFull}</div>
        </div>
    `;

    document.getElementById("modalDocContent").innerHTML = contentHtml;
    document.getElementById("docDetailsModal").classList.add("active");
}

function closeDocDetailsModal() {
    document.getElementById("docDetailsModal").classList.remove("active");
}

function copyOcrText() {
    const text = document.getElementById("ocrFullBox").innerText;
    navigator.clipboard.writeText(text).then(() => {
        alert("Texte OCR copié dans le presse-papiers !");
    }).catch(() => {
        // Fallback
    });
}

function clearLogs() {
    const box = document.getElementById("logStreamBox");
    if (box) box.innerHTML = "";
}
