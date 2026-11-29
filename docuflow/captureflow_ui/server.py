"""Serveur HTTP et API temps réel pour le Dashboard DocuFlow / CaptureFlow.

Fournit :
1. Les fichiers statiques du tableau de bord (HTML/CSS/JS).
2. Les endpoints REST de consultation, pilotage et IMPORT DE FICHIERS LOCAUX.
3. Le flux Server-Sent Events (SSE) pour l'affichage temps réel sans rafraîchissement.
"""

from http.server import HTTPServer, SimpleHTTPRequestHandler
import base64
import json
import logging
from pathlib import Path
import queue
import socketserver
import threading
import time
from typing import Any, Optional
from urllib.parse import parse_qs, urlparse

from docuflow.models import Document, DocumentStatus

logger = logging.getLogger("DocuFlow.DashboardServer")
# Dossier "static" situé à côté de ce fichier : contient index.html, CSS et JS
STATIC_DIR = Path(__file__).parent / "static"


class ThreadedHTTPServer(socketserver.ThreadingMixIn, HTTPServer):
    """Serveur HTTP multi-threadé permettant à chaque client SSE ou REST de vivre sur son thread."""
    # Les threads clients s'arrêtent avec le programme principal
    daemon_threads = True
    # Permet de relancer le serveur immédiatement sur le même port
    allow_reuse_address = True


class DashboardRequestHandler(SimpleHTTPRequestHandler):
    """Gestionnaire de requêtes HTTP REST et flux temps réel SSE."""

    def __init__(self, *args, **kwargs):
        # Sert les fichiers statiques depuis STATIC_DIR
        super().__init__(*args, directory=str(STATIC_DIR), **kwargs)

    @property
    def orchestrator(self):
        """Référence vers le composant d'orchestration global."""
        # L'orchestrateur est attaché au serveur dans DashboardServer.start()
        return getattr(self.server, "orchestrator", None)

    def end_headers(self) -> None:
        """Ajoute les en-têtes anti-cache pour forcer le rechargement immédiat du front."""
        self.send_header("Cache-Control", "no-store, no-cache, must-revalidate, max-age=0")
        self.send_header("Pragma", "no-cache")
        self.send_header("Expires", "0")
        super().end_headers()

    def do_GET(self) -> None:
        """Routage des requêtes GET."""
        parsed_url = urlparse(self.path)
        path = parsed_url.path

        if path == "/api/events":
            # Flux temps réel (SSE)
            self._handle_sse_stream()
        elif path == "/api/status":
            # État complet : métriques, workers, documents...
            self._send_json(self.orchestrator.get_full_status())
        elif path == "/api/documents":
            # Liste de tous les documents indexés
            docs = self.orchestrator.index.get_all_documents()
            self._send_json([d.to_dict() for d in docs])
        elif path == "/api/search":
            # Recherche par mot-clé : /api/search?q=...
            query_params = parse_qs(parsed_url.query)
            keyword = query_params.get("q", [""])[0]
            results = self.orchestrator.index.search(keyword)
            self._send_json([r.to_dict() for r in results])
        else:
            # Tout le reste : fichiers statiques ("/" renvoie index.html)
            if path in ("", "/"):
                self.path = "/index.html"
            super().do_GET()

    def do_POST(self) -> None:
        """Routage des commandes d'administration, démo et import de documents."""
        parsed_url = urlparse(self.path)
        path = parsed_url.path
        body = self._read_json_body()

        if path == "/api/lock/toggle":
            # Active/désactive le verrou de l'index (démo des race conditions)
            current_state = self.orchestrator.index.use_lock
            new_state = not current_state
            self.orchestrator.index.set_lock_enabled(new_state)
            # Prévient tous les clients connectés du changement
            self.orchestrator.event_bus.publish_from_thread("LOCK_TOGGLED", {"lock_enabled": new_state})
            self._send_json({"lock_enabled": new_state, "message": f"Verrou {'activé' if new_state else 'désactivé'}"})

        elif path == "/api/race-condition/test":
            # Test direct de concurrence : N threads écrivent en même temps dans l'index
            count = int(body.get("count", 50))
            stats = self.orchestrator.simulate_concurrent_index_writes(count=count)
            self._send_json({
                "status": "COMPLETED",
                "count": count,
                "lock_enabled": stats["lock_enabled"],
                "race_condition_gap": stats["race_condition_gap"],
                "vulnerable_counter": stats["vulnerable_counter"],
                "atomic_counter": stats["atomic_reference_counter"],
            })

        elif path == "/api/worker/kill":
            # Crash test : tue volontairement un worker pour tester la relance
            worker_id = int(body.get("worker_id", 0))
            killed = self.orchestrator.supervisor.simulate_worker_crash(worker_id)
            self._send_json({"worker_id": worker_id, "killed": killed})

        elif path == "/api/inject":
            # Injecte un lot de documents de test (avec option de crash sur le premier)
            count = int(body.get("count", 10))
            crash_first = bool(body.get("crash_first", False))
            self.orchestrator.inject_test_documents(count=count, inject_crash=crash_first)
            self._send_json({"status": "INJECTED", "count": count})

        elif path in ("/api/documents/new", "/api/documents/upload"):
            # Importation d'un document local ou création interactive
            # --- Lecture des champs avec valeurs par défaut ---
            filename = body.get("filename") or "document_importe.pdf"
            content = body.get("content") or ""
            client_name = body.get("client_name") or ""
            doc_type = body.get("doc_type") or "standard"
            channel = body.get("channel") or "Dossier"
            amount = body.get("amount_str")
            size_kb = int(body.get("size_kb", 12))
            # Nombre de pages estimé d'après la taille (≈ 1 page / 15 KB), minimum 1
            pages = max(1, int(body.get("pages", max(1, size_kb // 15 + 1))))
            # Document "poison" : fait planter le worker (démo de supervision)
            should_crash = bool(body.get("should_crash", False))

            # Si le contenu extrait est vide (ex: upload binaire PDF/Image), générer un contexte OCR cohérent
            if not content.strip():
                content = (
                    f"Document importé depuis la machine locale : {filename}\n"
                    f"Client identifié : {client_name or 'Entreprise Partenaire'}\n"
                    f"Catégorie documentaire : {doc_type}\n"
                    f"Montant extrait : {amount or 'Non spécifié'}\n"
                    f"Taille du fichier : {size_kb} KB. Numérisation certifiée DocuFlow GED."
                )

            # Enregistrement physique du fichier dans data/incoming ou data/processed
            # (fichier binaire décodé depuis le Base64, sinon le contenu texte)
            file_base64 = body.get("file_base64")
            dest_file = self.orchestrator.config.PROCESSED_DIR / filename
            try:
                if file_base64:
                    dest_file.write_bytes(base64.b64decode(file_base64))
                else:
                    dest_file.write_text(content, encoding="utf-8", errors="replace")
            except Exception as e:
                # L'échec d'écriture n'empêche pas l'ingestion du document
                logger.warning("Échec d'enregistrement physique du fichier: %s", e)

            # Construction de l'objet Document à envoyer au pipeline
            doc = Document(
                filename=filename,
                source_path=str(dest_file.resolve()),
                content=content,
                client_name=client_name or None,
                doc_type=doc_type,
                channel=channel,
                amount_str=amount,
                pages=pages,
                size_kb=size_kb,
                should_crash=should_crash,
                status=DocumentStatus.INGESTED,
            )

            # Ingestion dans le pipeline concurrent
            self.orchestrator.ingest_document(doc, source=channel)
            logger.info("Document local importé avec succès : %s (%d KB, canal: %s)", filename, size_kb, channel)

            self._send_json({
                "status": "ACCEPTED",
                "doc_id": doc.id,
                "filename": filename,
                "size_kb": size_kb,
                "channel": channel,
                "message": "Document importé et soumis au pipeline de calcul !"
            })

        elif path == "/api/index/clear":
            # Vide complètement l'index des documents
            self.orchestrator.index.clear()
            self._send_json({"status": "CLEARED"})

        elif path == "/api/documents/stage":
            # ---------------------------------------------------------------
            # STAGING : reçoit un document et le place en zone d'attente OCR
            # Le document N'EST PAS encore soumis aux workers multiprocessing.
            # L'utilisateur doit ensuite cliquer sur "Lancer l'OCR" (POST /api/ocr/launch).
            # ---------------------------------------------------------------
            filename  = body.get("filename") or "document_stage.pdf"
            content   = body.get("content") or ""
            client_name = body.get("client_name") or ""
            doc_type  = body.get("doc_type") or "standard"
            channel   = body.get("channel") or "Dossier"
            amount    = body.get("amount_str")
            size_kb   = int(body.get("size_kb", 12))
            pages     = max(1, int(body.get("pages", max(1, size_kb // 15 + 1))))
            should_crash = bool(body.get("should_crash", False))
            file_base64  = body.get("file_base64")

            if not content.strip():
                content = (
                    f"Document stagé en attente d'OCR : {filename}\n"
                    f"Client : {client_name or 'Entreprise Partenaire'}\n"
                    f"Catégorie : {doc_type}\n"
                    f"Montant : {amount or 'Non spécifié'}\n"
                    f"Taille : {size_kb} KB. Traitement OCR différé."
                )

            # Sauvegarde physique optionnelle du fichier
            dest_file = self.orchestrator.config.PROCESSED_DIR / filename
            try:
                if file_base64:
                    import base64 as _b64
                    dest_file.write_bytes(_b64.b64decode(file_base64))
                else:
                    dest_file.write_text(content, encoding="utf-8", errors="replace")
            except Exception as e:
                logger.warning("Échec sauvegarde fichier stagé: %s", e)

            doc = Document(
                filename=filename,
                source_path=str(dest_file.resolve()),
                content=content,
                client_name=client_name or None,
                doc_type=doc_type,
                channel=channel,
                amount_str=amount,
                pages=pages,
                size_kb=size_kb,
                should_crash=should_crash,
                status=DocumentStatus.STAGED,
            )

            self.orchestrator.stage_document(doc, source=channel)
            staged = self.orchestrator.get_staged_documents()

            self._send_json({
                "status": "STAGED",
                "doc_id": doc.id,
                "filename": filename,
                "staged_count": len(staged),
                "message": f"Document mis en file d'attente OCR ({len(staged)} en attente)",
            })

        elif path == "/api/ocr/launch":
            # ---------------------------------------------------------------
            # LANCEMENT BATCH : soumet tous les documents stagés en une fois
            # C'est ici que le multiprocessing entre en jeu : les N workers
            # reçoivent chacun un document et travaillent en parallèle.
            # ---------------------------------------------------------------
            count = self.orchestrator.launch_staged_ocr()
            self._send_json({
                "status": "LAUNCHED",
                "count": count,
                "message": f"{count} document(s) soumis simultanément aux workers multiprocessing !",
            })

        elif path == "/api/staged":
            # Retourne la liste des documents en zone de staging
            staged = self.orchestrator.get_staged_documents()
            self._send_json([d.to_dict() for d in staged])

        else:
            self.send_error(404, "Endpoint non trouvé")

    def _handle_sse_stream(self) -> None:
        """Gère le streaming continu Server-Sent Events (SSE)."""
        # En-têtes SSE : connexion longue qui reste ouverte
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Connection", "keep-alive")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()

        # Chaque client a sa propre file d'événements, alimentée par broadcast_event()
        client_queue: queue.Queue = queue.Queue(maxsize=100)
        self.server.register_sse_client(client_queue)

        try:
            # À la connexion, on rejoue l'historique pour que le client rattrape son retard
            history = self.orchestrator.event_bus.get_history()
            for evt in history:
                payload = f"data: {json.dumps(evt)}\n\n".encode("utf-8")
                self.wfile.write(payload)
            self.wfile.flush()

            # Boucle principale : envoie chaque nouvel événement dès qu'il arrive
            while getattr(self.server, "is_running", True):
                try:
                    event = client_queue.get(timeout=0.5)
                    payload = f"data: {json.dumps(event)}\n\n".encode("utf-8")
                    self.wfile.write(payload)
                    self.wfile.flush()
                except queue.Empty:
                    # Aucun événement : message "keep-alive" pour garder la connexion
                    # et détecter un client déconnecté
                    try:
                        self.wfile.write(b": keep-alive\n\n")
                        self.wfile.flush()
                    except (BrokenPipeError, ConnectionResetError):
                        break
        except (BrokenPipeError, ConnectionResetError):
            # Le client a fermé la page : situation normale
            pass
        finally:
            # Nettoyage : on retire toujours le client de la liste
            self.server.unregister_sse_client(client_queue)

    def _read_json_body(self) -> dict:
        """Lit et désérialise le corps d'une requête HTTP POST."""
        content_length = int(self.headers.get("Content-Length", 0))
        if content_length > 0:
            raw_data = self.rfile.read(content_length).decode("utf-8", errors="replace")
            try:
                return json.loads(raw_data)
            except Exception:
                # JSON invalide : on renvoie un dictionnaire vide
                return {}
        return {}

    def _send_json(self, data: Any, code: int = 200) -> None:
        """Envoie une réponse au format JSON."""
        encoded = json.dumps(data, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(encoded)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(encoded)

    def log_message(self, format: str, *args: Any) -> None:
        # Désactive les logs HTTP par défaut dans la console
        pass


class DashboardServer:
    """Wrapper démarrant et arrêtant le serveur web multi-threadé."""

    def __init__(self, host: str, port: int, orchestrator: Any) -> None:
        self.host = host
        self.port = port
        self.orchestrator = orchestrator
        self.server: Optional[ThreadedHTTPServer] = None
        self._thread: Optional[threading.Thread] = None
        # Ensemble des files des clients SSE connectés, protégé par un verrou
        # car il est modifié depuis plusieurs threads
        self._sse_clients: set[queue.Queue] = set()
        self._sse_lock = threading.Lock()

    def start(self) -> None:
        """Démarre le serveur HTTP dans un thread dédié."""
        self.server = ThreadedHTTPServer((self.host, self.port), DashboardRequestHandler)
        # Partage l'orchestrateur et les fonctions SSE avec les gestionnaires de requêtes
        self.server.orchestrator = self.orchestrator
        self.server.is_running = True
        self.server.register_sse_client = self._register_sse
        self.server.unregister_sse_client = self._unregister_sse

        self._thread = threading.Thread(
            target=self.server.serve_forever,
            name="DashboardHTTPServerThread",
            daemon=True,
        )
        self._thread.start()
        logger.info("Tableau de bord web accessible sur http://%s:%d", self.host, self.port)

    def broadcast_event(self, event_type: str, data: dict) -> None:
        """Diffuse un événement à l'ensemble des clients SSE connectés."""
        event = {
            "type": event_type,
            "data": data,
            "timestamp": time.time(),
        }
        with self._sse_lock:
            dead = []
            for q in self._sse_clients:
                try:
                    q.put_nowait(event)
                except queue.Full:
                    # File pleine = client trop lent ou mort : on le déconnecte
                    dead.append(q)
            for q in dead:
                self._sse_clients.discard(q)

    def _register_sse(self, q: queue.Queue) -> None:
        """Ajoute un client SSE à la liste de diffusion."""
        with self._sse_lock:
            self._sse_clients.add(q)

    def _unregister_sse(self, q: queue.Queue) -> None:
        """Retire un client SSE de la liste de diffusion."""
        with self._sse_lock:
            self._sse_clients.discard(q)

    def stop(self) -> None:
        """Arrêt propre du serveur web."""
        if self.server:
            self.server.is_running = False
            self.server.shutdown()
            self.server.server_close()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=1.5)


# Alias explicite pour le nouveau nom de l'interface
CaptureFlowServer = DashboardServer
