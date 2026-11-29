# Description du projet DocuFlow

**DocuFlow** est une plateforme de traitement de documents conçue pour gérer l’ingestion, l’analyse et la visualisation en temps réel de gros volumes de fichiers (factures, contrats, rapports, tickets, notifications, etc.). L’objectif principal est d’automatiser le flux complet : réception, pré‑traitement (OCR/NLP), indexation et suivi via un tableau de bord interactif.

## Architecture principale
- **Canaux d'ingestion concurrents** : trois canaux hétérogènes permettent d'adapter le protocole aux besoins métier :
  - `ThreadedSocketServer` (TCP, port 9099) : architecture *Veilleur / Exécutants* créant un thread système dédié par client connecté. Garantit une réception complète, ordonnée et sans perte avec accusé de réception (ACK). Idéal pour les documents officiels et factures.
  - `ThreadedUDPServer` (UDP, port 9098) : socket datagramme sans connexion (*fire-and-forget*) géré par un seul thread centralisé avec `recvfrom()`, optimal pour les flux haute fréquence (tickets de bornes, capteurs IoT).
  - `FolderWatcher` (Thread démon I/O) : surveillance en continu du dossier partagé `data/incoming/` avec détection de stabilité de taille avant archivage dans `data/processed/`, simulant l'arrivée de numérisations depuis un scanner réseau.
- **Orchestrateur & Sécurité Concurrente** : `DocuFlowOrchestrator` coordonne le cycle de vie complet de l'application. Il synchronise l'index inversé en mémoire via `threading.RLock` (pour prévenir les *Lost Updates*), journalise les événements de manière asynchrone via un thread d'audit dédié (`queue.Queue`), et fait le pont vers l'interface avec `call_soon_threadsafe`.
- **Multiprocessing & Superviseur** : le traitement CPU-intensif (OCR réel Tesseract, analyse lexicale NLP, hachage SHA-256) est déporté dans un pool de processus distincts (`worker.py`, `cpu_tasks.py`) via `multiprocessing.Process` et `mp.Queue`, contournant le GIL de Python. Un superviseur inspiré d'Erlang/OTP (`supervisor.py`) surveille `is_alive()`, distribue les tâches en *Round-Robin* et assure la résurrection automatique en cas de crash (*self-healing*).
- **Dashboard & Temps Réel** : l'interface Web (HTML5/CSS/JS) utilise les *Server-Sent Events* (SSE) pour afficher en temps réel l'état des workers, les métriques globales et les alertes sans rechargement de page. Elle intègre un Laboratoire interactif pour piloter les crash tests, le verrou d'index et les benchmarks.

## Fonctionnalité clé : mise en attente (Staging) et OCR par lot
Pour découpler l'ingestion du calcul lourd, un statut **`STAGED`** a été intégré. L'utilisateur peut importer plusieurs documents (par exemple 7 fichiers d'un coup), les visualiser dans la file d'attente sans solliciter les workers, puis déclencher un traitement groupé via le bouton **`🚀 Lancer l'OCR`**. Le superviseur distribue alors instantanément les documents sur les différents cœurs CPU du pool multiprocessing, divisant le temps de calcul global par le nombre de cœurs.

## Stack technologique
- **Langage** : Python 3.11 / 3.12 / 3.13, modules standards (`socket`, `threading`, `multiprocessing`, `asyncio`, `logging`).
- **Web** : Serveur HTTP multi-threadé (`captureflow_ui/server.py`), HTML5, CSS moderne, JavaScript (ES6) avec SSE.
- **Traitement CPU** : OCR Tesseract (via `pytesseract` / Pillow avec fallback automatique), analyse lexicale NLP et hachage cryptographique SHA-256.
- **Déploiement** : Application autonome lancée par `python3 run.py` (options `--workers`, `--port`, `--socket-port`, `--no-lock`), avec arrêt propre (*graceful shutdown*).

DocuFlow offre ainsi une solution complète, extensible et réactive pour la gestion de documents d’entreprise, du dépôt à l’analyse, tout en conservant une interface utilisateur claire et des capacités de mise à l’échelle grâce au multiprocessing.
