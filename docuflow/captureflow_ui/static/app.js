/**
 * CaptureFlow Frontend - Logique Client Temps Réel (SSE + REST) & Import Local.
 * Permet l'import direct de fichiers depuis l'ordinateur, le glisser-déposer,
 * la navigation et la surveillance des flux concurrents.
 */

/* ========================================================================= */
/*  ÉTAT GLOBAL DE L'APPLICATION                                             */
/* ========================================================================= */

// Connexion SSE (Server-Sent Events) ouverte vers le backend pour le temps réel
let eventSource = null;
// Dernière liste de documents reçue du serveur (sert aussi de base au filtrage)
let currentDocuments = [];
// Requête de recherche active (conservée pour réappliquer le filtre après chaque MAJ SSE)
let currentSearchQuery = "";
// Onglet actuellement affiché dans la sidebar
let activeTab = "documents";
// Mode d'affichage des documents : "grid" (grille) ou "list" (liste)
let currentViewMode = "grid";
// État du verrou d'indexation (true = verrou actif, donc pas de race condition)
let currentLockState = true;
// Nombre d'alertes (crashs de workers) reçues depuis le chargement de la page
let alertCount = 0;
// Fichier "en attente" dans la modale : contenu texte, contenu Base64 et taille
let stagedFileContent = "";
let stagedFileBase64 = "";
let stagedFileSizeKb = 12;

// File de staging locale : documents prêts à lancer en batch
let stagingQueue = [];   // [{filename, size_kb, payload}, ...]

/**
 * Initialisation au chargement de la page :
 * - ouvre le flux temps réel (SSE)
 * - récupère l'état initial
 * - relance une récupération complète toutes les 2,5 s (filet de sécurité
 *   au cas où des événements SSE seraient manqués)
 */
document.addEventListener("DOMContentLoaded", () => {
  initSSE();
  fetchStatus();
  setInterval(fetchStatus, 2500);
});

/**
 * Navigation par onglets (Sidebar).
 * Active le bouton correspondant et affiche uniquement la vue associée
 * (l'id de chaque vue suit le format "view-<nom_onglet>").
 */
function switchTab(tabName) {
  activeTab = tabName;
  // Met en surbrillance le bouton de l'onglet actif
  document.querySelectorAll(".sidebar-nav .nav-item").forEach((btn) => {
    btn.classList.toggle("active", btn.dataset.tab === tabName);
  });
  // Affiche la vue de l'onglet actif et masque les autres
  document.querySelectorAll(".tab-view").forEach((view) => {
    view.classList.toggle("active", view.id === `view-${tabName}`);
  });
}

/**
 * Bascule d'affichage Grille / Liste.
 * Le mode liste est géré uniquement par une classe CSS "view-list".
 */
function setViewMode(mode) {
  currentViewMode = mode;
  document
    .getElementById("btnViewGrid")
    .classList.toggle("active", mode === "grid");
  document
    .getElementById("btnViewList")
    .classList.toggle("active", mode === "list");
  const gridElem = document.getElementById("documentsGrid");
  gridElem.classList.toggle("view-list", mode === "list");
}

/* ========================================================================= */
/*  TEMPS RÉEL : SERVER-SENT EVENTS                                          */
/* ========================================================================= */

/**
 * Initialisation Server-Sent Events (SSE).
 * Ferme toute connexion existante avant d'en ouvrir une nouvelle, puis
 * décode chaque message JSON reçu et le transmet au gestionnaire d'événements.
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
 * Chaque événement possède un type (evt.type), des données (evt.data)
 * et un horodatage (evt.timestamp).
 */
function handleIncomingEvent(evt) {
  // Tous les événements sont tracés dans le journal
  appendLogStream(evt.type, evt.data, evt.timestamp);

  if (evt.type === "METRICS_TICK" || evt.type === "STATUS_UPDATE" || evt.type === "METRICS_UPDATE") {
    // Mise à jour périodique : métriques, workers et documents
    updateTelemetryBar(evt.data.metrics);
    updateDashboardKPIs(evt.data.metrics);
    if (evt.data.index_stats) {
      updateLockUI(evt.data.index_stats.lock_enabled, evt.data.index_stats.race_condition_gap);
    }
    if (evt.data.workers) updateWorkersTable(evt.data.workers);
    if (evt.data.documents) {
      currentDocuments = evt.data.documents;
      renderDocumentsFiltered();
    }
  } else if (evt.type === "DOC_INDEXED" || evt.type === "DOC_INGESTED") {
    // Un document a changé d'état : on recharge l'état complet
    fetchStatus();
  } else if (evt.type === "WORKER_CRASHED") {
    // Un worker s'est arrêté brutalement : on incrémente le badge et on crée une alerte
    alertCount++;
    updateAlertsBadge();
    addAlertCard(
      "CRASH",
      `Worker #${evt.data.worker_id} (PID ${evt.data.pid}) arrêté brutalement (Exitcode ${evt.data.exitcode}) !`,
    );
    fetchStatus();
  } else if (evt.type === "WORKER_RESURRECTED") {
    // Le superviseur a relancé le worker avec un nouveau PID
    addAlertCard(
      "RÉSURRECTION",
      `Worker #${evt.data.worker_id} réanimé par le superviseur (Nouveau PID ${evt.data.new_pid}).`,
    );
    fetchStatus();
  } else if (evt.type === "LOCK_TOGGLED") {
    // Le verrou d'indexation a été activé/désactivé
    updateLockUI(evt.data.lock_enabled);
  } else if (evt.type === "DOC_STAGED") {
    // Un document vient d'être mis en zone de staging
    updateStagingUI(evt.data.staged_count || 0, evt.data.filename, 0);
  } else if (evt.type === "OCR_BATCH_LAUNCHED") {
    // Le batch OCR a été lancé : tous les docs ont été soumis aux workers
    fetchStatus();
  }
}

/* ========================================================================= */
/*  RÉCUPÉRATION DE L'ÉTAT (REST)                                            */
/* ========================================================================= */

/**
 * Récupération périodique de l'état complet.
 * Appelle l'API REST /api/status et met à jour toute l'interface :
 * barre de télémétrie, KPI, workers, documents, répartition par canal
 * et état du verrou.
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
      renderDocumentsFiltered();
    }
    // Pourcentages de documents reçus par canal (TCP / Dossier / UDP)
    if (data.channels) {
      if (document.getElementById("countTcp"))
        document.getElementById("countTcp").innerText =
          data.channels.tcp_pct + "%";
      if (document.getElementById("countDossier"))
        document.getElementById("countDossier").innerText =
          data.channels.dossier_pct + "%";
      if (document.getElementById("countUdp"))
        document.getElementById("countUdp").innerText =
          data.channels.udp_pct + "%";
    }
    // État du verrou et nombre de documents perdus (race condition)
    if (data.index_stats) {
      updateLockUI(
        data.index_stats.lock_enabled,
        data.index_stats.race_condition_gap,
      );
    }
    // Synchronisation du compteur de staging
    syncStagingCount(data);
  } catch (e) {
    // Erreur réseau ignorée : le prochain cycle réessaiera
    console.warn("Erreur fetchStatus:", e);
  }
}

/**
 * Met à jour la sous-barre d'état (workers actifs, file d'attente, débit).
 * Affiche l'indicateur de panne uniquement si des workers sont en crash.
 */
function updateTelemetryBar(metrics) {
  if (!metrics) return;

  document.getElementById("txtActiveWorkers").innerText =
    `${metrics.active_workers} workers actifs`;
  document.getElementById("txtQueuePending").innerText =
    `File d'attente : ${metrics.queue_pending} doc(s)`;
  document.getElementById("txtThroughput").innerText =
    `${metrics.throughput_docs_sec} docs/s`;

  const crashedIndicator = document.getElementById("indicatorCrashed");
  if (metrics.crashed_workers > 0) {
    crashedIndicator.style.display = "flex";
    document.getElementById("txtCrashedWorkers").innerText =
      `${metrics.crashed_workers} en panne, relance...`;
  } else {
    crashedIndicator.style.display = "none";
  }
}

/**
 * Met à jour les compteurs du tableau de bord.
 * Le "race_condition_gap" représente l'écart entre documents ingérés et
 * indexés : s'il est > 0, des documents ont été perdus (accès concurrents
 * non protégés), ce qui est signalé en rouge.
 */
function updateDashboardKPIs(metrics) {
  if (!metrics) return;
  document.getElementById("kpiTotalIngested").innerText =
    metrics.total_ingested;
  document.getElementById("kpiTotalProcessed").innerText =
    metrics.total_processed;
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

/* ========================================================================= */
/*  AFFICHAGE DES DOCUMENTS                                                  */
/* ========================================================================= */

/**
 * Rendu des cartes de documents dans la grille.
 * Pour chaque document : badge du canal, badge de statut, métadonnées du
 * worker, mots-clés, montant et aperçu OCR. Un clic ouvre la modale détaillée.
 */
function renderDocumentsGrid(docs) {
  const grid = document.getElementById("documentsGrid");
  if (!grid) return;

  // Cas particulier : aucun document à afficher
  if (!docs || docs.length === 0) {
    grid.innerHTML =
      '<div class="empty-state">Aucun document dans le système. Cliquez sur "Importer local" ou "+ Nouveau document" pour en ajouter.</div>';
    return;
  }

  let html = "";
  docs.forEach((doc) => {
    // --- Canal d'origine : TCP par défaut, sinon Dossier ou UDP ---
    let channelClass = "channel-tcp";
    let channelLabel = doc.channel || "TCP";
    if (channelLabel.toLowerCase().includes("dossier")) {
      channelClass = "channel-dossier";
      channelLabel = "Dossier";
    } else if (channelLabel.toLowerCase().includes("udp")) {
      channelClass = "channel-udp";
      channelLabel = "UDP";
    }

    // --- Statut : "Traité" par défaut, adapté selon le statut serveur ---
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

    // --- Ligne de métadonnées : file d'attente ou worker qui a traité le doc ---
    let workerMeta = "";
    if (st === "QUEUED" || st === "INGESTED") {
      workerMeta = `File d'attente · ${doc.size_kb || 12} KB`;
    } else if (doc.worker_pid) {
      workerMeta = `Worker-${doc.worker_id} · PID ${doc.worker_pid} · ${doc.size_kb || 6} KB`;
    } else {
      workerMeta = `Worker-${doc.worker_id || 1} · ${doc.size_kb || 6} KB`;
    }

    // --- Tags : mots-clés extraits, à défaut le nom du client ---
    let tagsHtml = "";
    const keywords = doc.extracted_keywords || [];
    if (keywords.length > 0) {
      tagsHtml = keywords
        .map((k) => `<span class="doc-tag">${k}</span>`)
        .join(" ");
    } else if (doc.client_name) {
      tagsHtml = `<span class="doc-tag">${doc.client_name}</span>`;
    }

    // --- Montant (factures uniquement) ---
    let amountHtml = "";
    if (doc.amount_str) {
      amountHtml = `<div class="doc-amount">${doc.amount_str}</div>`;
    }

    // --- Aperçu OCR : extrait de 90 caractères + indice de confiance coloré ---
    let ocrPreviewHtml = "";
    const confPct =
      doc.ocr_confidence !== undefined
        ? Math.round(doc.ocr_confidence * 100)
        : null;
    if (doc.ocr_text || confPct !== null) {
      const confBadge = confPct !== null ? `${confPct}%` : "--";
      // Normalise les espaces/retours à la ligne avant de tronquer
      const snippet = (doc.ocr_text || doc.content || "")
        .replace(/\s+/g, " ")
        .trim();
      const displaySnippet =
        snippet.length > 90
          ? snippet.slice(0, 90) + "..."
          : snippet || "Texte en cours d'analyse...";
      ocrPreviewHtml = `
                <div class="ocr-card-preview" title="Texte OCR extrait">
                    <div class="ocr-preview-title">
                        <span>🔍 OCR extrait</span>
                        <span style="color: ${confPct >= 80 ? "#16a34a" : "#d97706"}">Confiance ${confBadge}</span>
                    </div>
                    <div class="ocr-preview-snippet">${displaySnippet}</div>
                </div>
            `;
    }

    // Identifiant unique (le backend peut renvoyer "doc_id" ou "id")
    const docUniqueId = doc.doc_id || doc.id || "";

    // --- Assemblage de la carte complète ---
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
 * Affiche les documents en respectant le filtre de recherche actif.
 * Appelée après chaque mise à jour SSE pour ne pas écraser le filtre.
 */
function renderDocumentsFiltered() {
  if (!currentSearchQuery) {
    renderDocumentsGrid(currentDocuments);
    return;
  }
  const filtered = currentDocuments.filter((d) => {
    const fn = (d.filename || "").toLowerCase();
    const cl = (d.client_name || "").toLowerCase();
    return fn.includes(currentSearchQuery) || cl.includes(currentSearchQuery);
  });
  renderDocumentsGrid(filtered);
}

/**
 * Filtrage dynamique lors de la saisie dans la barre de recherche.
 * La recherche porte sur le nom de fichier et le client uniquement.
 * Les mots-clés OCR sont exclus pour éviter les faux positifs.
 */
function handleSearchInput(e) {
  currentSearchQuery = e.target.value.toLowerCase().trim();
  renderDocumentsFiltered();
}

/**
 * Bouton "Filtre" : place simplement le curseur dans la barre de recherche.
 */
function toggleFilterMenu() {
  const input = document.getElementById("documentSearchInput");
  input.focus();
}

/* ========================================================================= */
/*  SUPERVISION DES WORKERS                                                  */
/* ========================================================================= */

/**
 * TABLE DES WORKERS.
 * Affiche pour chaque worker : PID, état, documents traités, nombre de
 * redémarrages et un bouton de "crash test" pour simuler une panne.
 */
function updateWorkersTable(workers) {
  const tbody = document.getElementById("workersTableBody");
  if (!tbody || !workers) return;

  let html = "";
  workers.forEach((w) => {
    // Couleur du badge selon l'état du worker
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
                <td><strong style="color: ${w.restarts_count > 0 ? "#dc2626" : "inherit"}">${w.restarts_count}</strong></td>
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

/* ========================================================================= */
/*  LABORATOIRE : VERROU, CRASH TEST, INJECTION                              */
/* ========================================================================= */

/**
 * VERROU (LABORATOIRE).
 * Met à jour le bouton du verrou : actif (sécurisé) ou désactivé
 * (provoque volontairement des race conditions pour la démonstration).
 * "gap" = nombre de documents perdus à cause des accès concurrents.
 */
function updateLockUI(isLocked, gap = 0) {
  currentLockState = isLocked;
  const btn = document.getElementById("btnLabLock");
  const icon = document.getElementById("labLockIcon");
  const text = document.getElementById("labLockText");
  const gapElem = document.getElementById("labRaceGapVal");

  if (gapElem) {
    gapElem.innerText = gap;
    gapElem.style.color = gap > 0 ? "#dc2626" : (isLocked ? "#16a34a" : "inherit");
  }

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

/**
 * Lance le test direct d'écritures concurrentes dans l'index.
 * Déclenche 10 threads simultanés qui écrivent 50 documents dans l'index en même temps.
 * Permet d'observer immédiatement les Lost Updates (mises à jour perdues) si le verrou est désactivé.
 */
async function runRaceConditionTest(count = 50) {
  const btn = document.getElementById("btnRunRaceTest");
  const origText = btn ? btn.innerText : "";
  if (btn) {
    btn.disabled = true;
    btn.innerText = "⏳ Écritures en cours...";
  }
  try {
    const res = await fetch("/api/race-condition/test", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ count: count }),
    });
    const data = await res.json();
    updateLockUI(data.lock_enabled, data.race_condition_gap);
    fetchStatus();
  } catch (e) {
    alert("Erreur test race condition: " + e);
  } finally {
    if (btn) {
      btn.disabled = false;
      btn.innerText = origText;
    }
  }
}

/**
 * Demande au serveur de basculer l'état du verrou, puis met à jour l'interface.
 */
async function toggleLock() {
  try {
    const res = await fetch("/api/lock/toggle", { method: "POST" });
    const data = await res.json();
    updateLockUI(data.lock_enabled);
  } catch (e) {
    alert("Erreur toggle verrou: " + e);
  }
}

/**
 * Crash test : demande au serveur de tuer brutalement un worker précis
 * pour observer la réaction du superviseur (relance automatique).
 */
async function killWorker(workerId) {
  try {
    await fetch("/api/worker/kill", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ worker_id: workerId }),
    });
  } catch (e) {
    alert("Erreur crash test: " + e);
  }
}

/**
 * Injection d'un lot de documents de test dans le pipeline.
 * @param {number} count - nombre de documents à générer
 * @param {boolean} crashFirst - si vrai, le premier document fait planter son worker
 */
async function injectBatch(count, crashFirst = false) {
  try {
    await fetch("/api/inject", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ count: count, crash_first: crashFirst }),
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
 * Envoie immédiatement le fichier choisi au pipeline.
 */
async function handleDirectFileUpload(event) {
  const file = event.target.files && event.target.files[0];
  if (!file) return;
  await processAndUploadFile(file);
  event.target.value = ""; // Reset : permet de re-sélectionner le même fichier
}

/**
 * Sélection de fichier dans la modale "Nouveau document".
 * Ne l'envoie pas : pré-remplit seulement le formulaire.
 */
function handleModalFileSelect(event) {
  const file = event.target.files && event.target.files[0];
  if (!file) return;
  populateModalWithFile(file);
}

/**
 * Analyse un fichier local et pré-remplit les champs de la modale
 * (nom, client, type, contenu) en se basant sur son nom et son contenu.
 */
function populateModalWithFile(file) {
  // Taille en KB (minimum 1)
  const sizeKb = Math.max(1, Math.round(file.size / 1024));
  stagedFileSizeKb = sizeKb;

  // Mise à jour de la pastille de prévisualisation
  document.getElementById("modalSelectedName").innerText = file.name;
  document.getElementById("modalSelectedSize").innerText = `(${sizeKb} KB)`;
  document.getElementById("modalFilePill").style.display = "inline-flex";

  // Pré-remplissage du nom de fichier
  document.getElementById("docInputFilename").value = file.name;

  // Déduction intelligente du client à partir du nom du fichier
  const lowerName = file.name.toLowerCase();
  let clientGuess = "Entreprise";
  if (lowerName.includes("peugeot")) clientGuess = "Peugeot";
  else if (lowerName.includes("renault")) clientGuess = "Renault";
  else if (lowerName.includes("citroen")) clientGuess = "Citroën";
  else if (lowerName.includes("ahmed")) clientGuess = "Ahmed";
  else if (lowerName.includes("total")) clientGuess = "TotalEnergies";
  else if (lowerName.includes("sanofi")) clientGuess = "Sanofi";
  document.getElementById("docInputClient").value = clientGuess;

  // Déduction du type de document à partir du nom du fichier
  if (lowerName.includes("facture"))
    document.getElementById("docInputType").value = "facture";
  else if (lowerName.includes("contrat"))
    document.getElementById("docInputType").value = "contrat";
  else if (lowerName.includes("ticket"))
    document.getElementById("docInputType").value = "ticket";
  else if (lowerName.includes("courrier"))
    document.getElementById("docInputType").value = "courrier";

  // Lecture du contenu en Base64 (pour tout type de fichier, envoyé au serveur)
  stagedFileBase64 = "";
  const base64Reader = new FileReader();
  base64Reader.onload = (e) => {
    const dataUrl = e.target.result || "";
    // Le résultat est de la forme "data:<type>;base64,<données>" : on garde la partie données
    stagedFileBase64 = dataUrl.includes(",") ? dataUrl.split(",")[1] : "";
  };
  base64Reader.readAsDataURL(file);

  // Lecture du contenu texte (aperçu limité aux 500 premiers caractères)
  const reader = new FileReader();
  reader.onload = (e) => {
    stagedFileContent = e.target.result || "";
    document.getElementById("docInputContent").value = stagedFileContent.slice(
      0,
      500,
    );
  };
  // Tente de lire comme texte
  if (
    file.type.startsWith("text/") ||
    file.name.endsWith(".txt") ||
    file.name.endsWith(".json") ||
    file.name.endsWith(".csv")
  ) {
    reader.readAsText(file);
  } else {
    // Fichier binaire (PDF, image) : on affiche un texte de substitution,
    // l'OCR réel sera fait côté serveur
    stagedFileContent = `Fichier binaire ${file.name} (${sizeKb} KB). Numérisation OCR en cours d'exécution.`;
    document.getElementById("docInputContent").value = stagedFileContent;
  }
}

/**
 * Envoi direct d'un fichier sélectionné vers le pipeline.
 * Construit la charge utile (métadonnées déduites du nom + fichier en Base64)
 * et la poste sur /api/documents/upload.
 */
async function processAndUploadFile(file) {
  const sizeKb = Math.max(1, Math.round(file.size / 1024));
  const lowerName = file.name.toLowerCase();

  // Déduction du client à partir du nom du fichier
  let clientGuess = "Client";
  if (lowerName.includes("peugeot")) clientGuess = "Peugeot";
  else if (lowerName.includes("renault")) clientGuess = "Renault";
  else if (lowerName.includes("citroen")) clientGuess = "Citroën";
  else if (lowerName.includes("ahmed")) clientGuess = "Ahmed";

  // Déduction du type de document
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
      // Montant fictif généré aléatoirement pour les factures (démo)
      amount_str:
        docType === "facture"
          ? `${Math.floor(Math.random() * 800 + 100)},00 €`
          : null,
      // Un nom contenant "crash" ou "poison" simule un document qui fait planter le worker
      should_crash: lowerName.includes("crash") || lowerName.includes("poison"),
    };

    try {
      const res = await fetch("/api/documents/upload", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payload),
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

// Survol de la zone de dépôt : empêche le comportement par défaut du navigateur
// (ouverture du fichier) et applique un style visuel
function handleModalDragOver(e) {
  e.preventDefault();
  document.getElementById("modalDropZone").classList.add("dragover");
}

// Le fichier quitte la zone de dépôt : retire le style visuel
function handleModalDragLeave(e) {
  e.preventDefault();
  document.getElementById("modalDropZone").classList.remove("dragover");
}

// Dépôt du fichier : pré-remplit la modale avec le premier fichier déposé
function handleModalDrop(e) {
  e.preventDefault();
  document.getElementById("modalDropZone").classList.remove("dragover");
  const file = e.dataTransfer.files && e.dataTransfer.files[0];
  if (file) populateModalWithFile(file);
}

/* --- Drag and drop global (sur toute la fenêtre) --- */

// Compteur d'entrées/sorties de glissement : évite que l'overlay clignote
// quand le curseur passe au-dessus d'éléments enfants
let globalDragCounter = 0;

// Un fichier survole la fenêtre : affiche l'overlay de dépôt
function handleGlobalDragOver(e) {
  e.preventDefault();
  globalDragCounter++;
  document.getElementById("globalDropOverlay").classList.add("active");
}

// Le fichier quitte la fenêtre : masque l'overlay quand le compteur retombe à 0
function handleGlobalDragLeave(e) {
  e.preventDefault();
  globalDragCounter--;
  if (globalDragCounter <= 0) {
    document.getElementById("globalDropOverlay").classList.remove("active");
    globalDragCounter = 0;
  }
}

// Dépôt n'importe où dans la fenêtre : envoi direct du fichier au pipeline
function handleGlobalDrop(e) {
  e.preventDefault();
  globalDragCounter = 0;
  document.getElementById("globalDropOverlay").classList.remove("active");

  const file = e.dataTransfer.files && e.dataTransfer.files[0];
  if (file) {
    processAndUploadFile(file);
  }
}

/* ========================================================================= */
/*  MODALE "NOUVEAU DOCUMENT"                                                */
/* ========================================================================= */

/**
 * Ouvre la modale de création de document.
 */
function openNewDocumentModal() {
  document.getElementById("newDocModal").classList.add("active");
}

/**
 * Ferme la modale de création de document.
 */
function closeNewDocumentModal() {
  document.getElementById("newDocModal").classList.remove("active");
}

/**
 * Soumission du formulaire de création : envoie les valeurs saisies
 * (ou le fichier préparé) à /api/documents/new, puis réinitialise la modale.
 */
async function handleNewDocumentSubmit(e) {
  e.preventDefault(); // Empêche le rechargement de la page
  const payload = {
    filename: document.getElementById("docInputFilename").value,
    client_name: document.getElementById("docInputClient").value,
    channel: document.getElementById("docInputChannel").value,
    doc_type: document.getElementById("docInputType").value,
    amount_str: document.getElementById("docInputAmount").value || null,
    size_kb: stagedFileSizeKb || 12,
    content:
      document.getElementById("docInputContent").value ||
      stagedFileContent ||
      "Contenu du document",
    file_base64: stagedFileBase64 || null,
    // Case à cocher : simule un document "poison" qui fait planter le worker
    should_crash: document.getElementById("docInputCrash").checked,
  };

  try {
    await fetch("/api/documents/new", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    closeNewDocumentModal();
    // Réinitialisation du formulaire et du fichier préparé
    e.target.reset();
    document.getElementById("modalFilePill").style.display = "none";
    stagedFileContent = "";
    stagedFileBase64 = "";
    fetchStatus();
  } catch (err) {
    alert("Erreur création document : " + err);
  }
}

/* ========================================================================= */
/*  ALERTES ET JOURNAL                                                       */
/* ========================================================================= */

/**
 * Alertes.
 * Ajoute une carte en haut de la liste des alertes : rouge pour un crash,
 * bleue pour une résurrection de worker.
 */
function addAlertCard(type, message) {
  const list = document.getElementById("alertsList");
  if (!list) return;

  // Supprime le message "aucune alerte" lors de la première alerte
  const empty = list.querySelector(".empty-state");
  if (empty) list.innerHTML = "";

  const card = document.createElement("div");
  card.className = "lab-card";
  card.style.borderLeft =
    type === "CRASH" ? "4px solid #dc2626" : "4px solid #2563eb";
  card.innerHTML = `
        <div style="display: flex; justify-content: space-between; font-size: 12px; color: #6b7280;">
            <strong style="color: ${type === "CRASH" ? "#dc2626" : "#2563eb"}">[${type}]</strong>
            <span>${new Date().toLocaleTimeString()}</span>
        </div>
        <div style="font-size: 13.5px; font-weight: 600;">${message}</div>
    `;
  // Les alertes les plus récentes apparaissent en premier
  list.insertBefore(card, list.firstChild);
}

/**
 * Met à jour la pastille du nombre d'alertes dans la sidebar.
 */
function updateAlertsBadge() {
  const badge = document.getElementById("alertsCount");
  if (badge && alertCount > 0) {
    badge.innerText = alertCount;
    badge.style.display = "inline-block";
  }
}

/**
 * Stream de journalisation (Vue Journal).
 * Ajoute chaque événement reçu en haut du journal et limite
 * l'historique à 100 lignes pour ne pas alourdir la page.
 */
function appendLogStream(type, data, timestamp) {
  const box = document.getElementById("logStreamBox");
  if (!box) return;

  // Le timestamp serveur est en secondes : conversion en millisecondes
  const timeStr = timestamp
    ? new Date(timestamp * 1000).toLocaleTimeString()
    : new Date().toLocaleTimeString();
  const line = document.createElement("div");
  line.className = "log-line";
  line.innerHTML = `<span style="color: #64748b;">${timeStr}</span> <strong style="color: #38bdf8;">[${type}]</strong> ${JSON.stringify(data)}`;
  box.insertBefore(line, box.firstChild);

  // Supprime la ligne la plus ancienne au-delà de 100 entrées
  if (box.children.length > 100) box.removeChild(box.lastChild);
}

/* ========================================================================= */
/*  MODALE DE DÉTAILS DU DOCUMENT                                            */
/* ========================================================================= */

/**
 * MODAL DE CONSULTATION DU DOCUMENT ET DE L'OCR.
 * Retrouve le document par son identifiant puis affiche ses métadonnées
 * (statut, worker, client, confiance OCR, SHA-256, mots-clés) et le texte
 * OCR complet.
 */
function openDocDetailsModal(docId) {
  // Les documents peuvent exposer leur identifiant sous "id" ou "doc_id"
  const doc = currentDocuments.find(
    (d) => d.id === docId || d.doc_id === docId,
  );
  if (!doc) {
    console.warn("Document introuvable :", docId);
    return;
  }

  // En-tête de la modale : titre et sous-titre (ID, source, date de traitement)
  document.getElementById("modalDocTitle").innerText =
    doc.filename || "Document";
  const dateStr = doc.processed_at
    ? new Date(doc.processed_at * 1000).toLocaleString()
    : new Date().toLocaleString();
  document.getElementById("modalDocSubtitle").innerText =
    `ID: ${doc.doc_id || doc.id} · Source: ${doc.channel || "Dossier"} · Traité le: ${dateStr}`;

  // Données dérivées : confiance OCR (%), mots-clés en tags, texte OCR complet
  const confVal =
    doc.ocr_confidence !== undefined
      ? Math.round(doc.ocr_confidence * 100)
      : 100;
  const keywords =
    (doc.extracted_keywords || [])
      .map((k) => `<span class="doc-tag">${k}</span>`)
      .join(" ") || "<em>Aucun mot-clé</em>";
  const ocrTextFull =
    doc.ocr_text || doc.content || "Aucun texte extrait pour ce document.";

  // Corps de la modale : grille de métadonnées + zone de texte OCR
  const contentHtml = `
        <div class="details-grid-meta">
            <div class="meta-item">
                <strong>Statut du document</strong>
                <span class="badge-status status-${(doc.status || "traite").toLowerCase()}">${doc.status || "Traité"}</span>
            </div>
            <div class="meta-item">
                <strong>Supervision Multiprocessing</strong>
                Worker-${doc.worker_id ?? 0} (PID ${doc.worker_pid || "---"}) · ${doc.execution_time_ms || 0.5} ms
            </div>
            <div class="meta-item">
                <strong>Client & Catégorie</strong>
                ${doc.client_name || "Générique"} · ${doc.doc_type || "standard"} (${doc.size_kb || 12} KB)
            </div>
            <div class="meta-item">
                <strong>Précision OCR Tesseract</strong>
                <span class="ocr-badge" style="background: ${confVal >= 75 ? "#dcfce7" : "#fef3c7"}; color: ${confVal >= 75 ? "#166534" : "#b45309"}">
                    🎯 ${confVal}% de confiance
                </span>
            </div>
            <div class="meta-item" style="grid-column: span 2;">
                <strong>Empreinte SHA-256 (Intégrité & Déduplication)</strong>
                <code style="word-break: break-all; font-size: 11px;">${doc.checksum_sha256 || "---"}</code>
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

/**
 * Ferme la modale de détails du document.
 */
function closeDocDetailsModal() {
  document.getElementById("docDetailsModal").classList.remove("active");
}

/**
 * Copie le texte OCR affiché dans le presse-papiers et confirme par une alerte.
 */
function copyOcrText() {
  const text = document.getElementById("ocrFullBox").innerText;
  navigator.clipboard
    .writeText(text)
    .then(() => {
      alert("Texte OCR copié dans le presse-papiers !");
    })
    .catch(() => {
      // Fallback : aucun traitement si le presse-papiers est inaccessible
    });
}

/**
 * Vide le journal d'événements affiché.
 */
function clearLogs() {
  const box = document.getElementById("logStreamBox");
  if (box) box.innerHTML = "";
}

/* ========================================================================= */
/*  ZONE DE STAGING : Upload groupé + Lancement OCR batch                   */
/* ========================================================================= */

/**
 * Gère la sélection de fichiers pour le staging (Tableau de bord & Laboratoire).
 * Chaque fichier est lu en Base64 et ajouté à la file locale `stagingQueue`,
 * puis posté sur /api/documents/stage (zone d'attente côté serveur).
 */
async function handleStagingFileSelect(event) {
  const files = Array.from(event.target.files || []);
  if (!files.length) return;

  for (const file of files) {
    await stageOneFile(file);
  }
  event.target.value = ""; // reset input pour permettre re-sélection
}

/**
 * Encode un fichier en Base64 et l'envoie au backend sur /api/documents/stage.
 * Met à jour le compteur et la liste visuelle.
 */
async function stageOneFile(file) {
  const sizeKb = Math.max(1, Math.round(file.size / 1024));
  const lowerName = file.name.toLowerCase();

  let clientGuess = "Client";
  if (lowerName.includes("peugeot"))  clientGuess = "Peugeot";
  else if (lowerName.includes("renault")) clientGuess = "Renault";
  else if (lowerName.includes("ahmed"))   clientGuess = "Ahmed";
  else if (lowerName.includes("total"))   clientGuess = "TotalEnergies";

  let docType = "standard";
  if (lowerName.includes("facture"))  docType = "facture";
  else if (lowerName.includes("contrat")) docType = "contrat";
  else if (lowerName.includes("ticket"))  docType = "ticket";

  // Lecture Base64
  const base64Data = await new Promise((resolve) => {
    const reader = new FileReader();
    reader.onload = (e) => {
      const dataUrl = e.target.result || "";
      resolve(dataUrl.includes(",") ? dataUrl.split(",")[1] : "");
    };
    reader.readAsDataURL(file);
  });

  const payload = {
    filename: file.name,
    client_name: clientGuess,
    doc_type: docType,
    channel: "Dossier",
    size_kb: sizeKb,
    content: `Fichier ${file.name} en attente d'OCR (${sizeKb} KB).`,
    file_base64: base64Data,
    amount_str: docType === "facture" ? `${Math.floor(Math.random() * 800 + 100)},00 €` : null,
    should_crash: lowerName.includes("crash") || lowerName.includes("poison"),
  };

  try {
    const res = await fetch("/api/documents/stage", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    const data = await res.json();
    updateStagingUI(data.staged_count, file.name, sizeKb);
  } catch (err) {
    console.error("Erreur staging:", err);
  }
}

/**
 * Met à jour tous les affichages de la file de staging :
 * - Compteur dans le bouton "Lancer l'OCR"
 * - Badge orange dans le titre
 * - Ligne dans la liste visuelle
 * - Badge du labo
 */
function updateStagingUI(count, lastFilename, sizeKb) {
  // Compteur dans le bouton "Lancer l'OCR" (Tableau de bord)
  const countEl = document.getElementById("stagingCount");
  if (countEl) countEl.innerText = count;

  // Bouton "Lancer l'OCR" activé ou non
  const btnLaunch = document.getElementById("btnLaunchOCR");
  if (btnLaunch) {
    btnLaunch.disabled = count === 0;
    btnLaunch.style.opacity = count === 0 ? "0.5" : "1";
  }

  // Badge orange dans le titre du panneau
  const badge = document.getElementById("stagingBadge");
  if (badge) {
    badge.innerText = count;
    badge.style.display = count > 0 ? "inline-block" : "none";
  }

  // Compteur du Laboratoire
  const labCount = document.getElementById("labStagingCount");
  if (labCount) labCount.innerText = count;

  // Message vide / liste
  const emptyEl = document.getElementById("stagingEmpty");
  if (emptyEl) emptyEl.style.display = count === 0 ? "block" : "none";

  // Ajout d'une ligne dans la liste visuelle
  if (lastFilename) {
    const queueEl = document.getElementById("stagingQueue");
    if (queueEl) {
      const row = document.createElement("div");
      row.style.cssText =
        "display:flex; align-items:center; gap:10px; padding:8px 12px;" +
        "background:#f8fafc; border-radius:8px; border:1px solid #e2e8f0; font-size:13px;";
      row.innerHTML = `
        <span>📄</span>
        <span style="flex:1; font-weight:600; color:#1e293b;">${lastFilename}</span>
        <span style="color:#64748b;">${sizeKb} KB</span>
        <span style="background:#fef3c7; color:#b45309; padding:2px 8px; border-radius:12px; font-size:11px; font-weight:700;">EN ATTENTE</span>
      `;
      // On retire le message vide si présent, puis on ajoute la ligne
      const empty = queueEl.querySelector("#stagingEmpty");
      if (empty) empty.style.display = "none";
      queueEl.appendChild(row);
    }
  }
}

/**
 * Soumet tous les documents stagés au backend d'un seul clic.
 * Le backend les envoie en masse aux workers multiprocessing.
 */
async function launchStagedOCR() {
  const countEl = document.getElementById("stagingCount");
  const count = parseInt(countEl ? countEl.innerText : "0");
  if (count === 0) {
    alert("Aucun document en file d'attente. Ajoutez d'abord des fichiers.");
    return;
  }

  try {
    const res = await fetch("/api/ocr/launch", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({}),
    });
    const data = await res.json();

    // Réinitialisation de l'UI de staging
    const queueEl = document.getElementById("stagingQueue");
    if (queueEl) {
      queueEl.innerHTML = `<div class="empty-state" id="stagingEmpty" style="font-size:13px; padding:20px; text-align:center; color:var(--text-muted);">
        Aucun document en attente — ajoutez des fichiers puis cliquez sur "Lancer l'OCR"
      </div>`;
    }
    updateStagingUI(0, null, 0);

    // Résultat dans le Laboratoire Scène 2
    const labBox = document.getElementById("labBatchBox");
    const labResult = document.getElementById("labBatchResult");
    if (labBox && labResult) {
      labBox.style.display = "block";
      labResult.innerText = `${data.count} documents soumis simultanément aux workers ! 🎉`;
    }

    fetchStatus();
  } catch (err) {
    alert("Erreur lancement OCR: " + err);
  }
}

/**
 * Synchronise le compteur de staging avec l'état serveur (en cas de rechargement).
 */
function syncStagingCount(statusData) {
  const staged = statusData.staged_documents || [];
  const count = staged.length;
  updateStagingUI(count, null, 0);
}
