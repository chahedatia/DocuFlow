# Description du projet DocuFlow

**DocuFlow** est une plateforme de traitement de documents conçue pour gérer l’ingestion, l’analyse et la visualisation en temps réel de gros volumes de fichiers (factures, contrats, rapports, tickets, notifications, etc.). L’objectif principal est d’automatiser le flux complet : réception, pré‑traitement (OCR/NLP), indexation et suivi via un tableau de bord interactif.

## Architecture principale
- **Serveurs d’ingestion** : deux serveurs réseau séparés permettent de choisir le protocole adapté :
  - `ThreadedSocketServer` (TCP, port 9099) utilise un thread dédié par client et garantit la réception complète du document (préfixe de 4 octets + JSON). Idéal pour les fichiers lourds.
  - `ThreadedUDPServer` (UDP, port 9098) fonctionne en mode *fire‑and‑forget* avec un seul thread gérant tous les datagrammes, parfait pour les notifications rapides (tickets de parking, etc.).
- **Orchestrateur** : `DocuFlowOrchestrator` centralise le suivi des documents, les états (`NEW`, `STAGED`, `PROCESSING`, `COMPLETED`, `FAILED`) et les métriques système. Il expose des API REST utilisables depuis l’interface web.
- **Multiprocessing** : le traitement CPU‑intensif (OCR, hash, NLP) est déporté dans des processus distincts (`worker.py`, `cpu_tasks.py`) via le module `multiprocessing`, contournant le GIL de Python. Un superviseur (`supervisor.py`) gère le pool de workers, la file d’attente et le ré‑essai en cas d’erreur.
- **Dashboard** : l’interface HTML/JS utilise les Server‑Sent Events (SSE) pour afficher en temps réel l’état des workers, les métriques (documents traités, en cours, en attente) et permet d’interagir (lancer un OCR batch, marquer les documents comme *staged*, etc.).

## Fonctionnalité récente : mise en attente et OCR par lot
Pour éviter que l’OCR ne se lance automatiquement à l’import, un nouveau statut **STAGED** (ou `PENDING_OCR`) a été ajouté. Lors de l’upload, le document passe à cet état et l’utilisateur peut sélectionner plusieurs documents, cliquer sur **Lancer OCR** et déclencher un traitement en lot via le superviseur. Cette amélioration réduit la charge instantanée du serveur, offre plus de contrôle à l’utilisateur et exploite pleinement le pool de workers multiprocessing.

## Stack technologique
- **Langage** : Python 3.11, modules standards (`socketserver`, `multiprocessing`, `logging`).
- **Web** : Flask‑like serveur intégré (`captureflow_ui/server.py`), HTML5, CSS, JavaScript (ES6) avec SSE.
- **Traitement** : Bibliothèques OCR (ex. Tesseract) et NLP (ex. spaCy) appelées depuis `cpu_tasks.py`.
- **Déploiement** : Application autonome qui peut être exécutée localement (`python -m docuflow.orchestrator`) ou conteneurisée.

DocuFlow offre ainsi une solution complète, extensible et réactive pour la gestion de documents d’entreprise, du dépôt à l’analyse, tout en conservant une interface utilisateur claire et des capacités de mise à l’échelle grâce au multiprocessing.
