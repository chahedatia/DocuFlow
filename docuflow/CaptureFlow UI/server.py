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
STATIC_DIR = Path(__file__).parent / "static"


class ThreadedHTTPServer(socketserver.ThreadingMixIn, HTTPServer):
    """Serveur HTTP multi-threadé permettant à chaque client SSE ou REST de vivre sur son thread."""
    daemon_threads = True
    allow_reuse_address = True


class DashboardRequestHandler(SimpleHTTPRequestHandler):
    """Gestionnaire de requêtes HTTP REST et flux temps réel SSE."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=str(STATIC_DIR), **kwargs)

    @property
    def orchestrator(self):
        """Référence vers le composant d'orchestration global."""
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
            self._handle_sse_stream()
        elif path == "/api/status":
            self._send_json(self.orchestrator.get_full_status())
        elif path == "/api/documents":
            docs = self.orchestrator.index.get_all_documents()
            self._send_json([d.to_dict() for d in docs])
        elif path == "/api/search":
            query_params = parse_qs(parsed_url.query)
            keyword = query_params.get("q", [""])[0]
            results = self.orchestrator.index.search(keyword)
            self._send_json([r.to_dict() for r in results])
        else:
            if path in ("", "/"):
                self.path = "/index.html"
            super().do_GET()

    def do_POST(self) -> None:
        """Routage des commandes d'administration, démo et import de documents."""
        parsed_url = urlparse(self.path)
        path = parsed_url.path
        body = self._read_json_body()

        if path == "/api/lock/toggle":
            current_state = self.orchestrator.index.use_lock
            new_state = not current_state
            self.orchestrator.index.set_lock_enabled(new_state)
            self.orchestrator.event_bus.publish_from_thread("LOCK_TOGGLED", {"lock_enabled": new_state})
            self._send_json({"lock_enabled": new_state, "message": f"Verrou {'activé' if new_state else 'désactivé'}"})

        elif path == "/api/worker/kill":
            worker_id = int(body.get("worker_id", 0))
            killed = self.orchestrator.supervisor.simulate_worker_crash(worker_id)
            self._send_json({"worker_id": worker_id, "killed": killed})

        elif path == "/api/inject":
            count = int(body.get("count", 10))
            crash_first = bool(body.get("crash_first", False))
            self.orchestrator.inject_test_documents(count=count, inject_crash=crash_first)
            self._send_json({"status": "INJECTED", "count": count})

        elif path in ("/api/documents/new", "/api/documents/upload"):
            # Importation d'un document local ou création interactive
            filename = body.get("filename") or "document_importe.pdf"
            content = body.get("content") or ""
            client_name = body.get("client_name") or ""
            doc_type = body.get("doc_type") or "standard"
            channel = body.get("channel") or "Dossier"
            amount = body.get("amount_str")
            size_kb = int(body.get("size_kb", 12))
            pages = max(1, int(body.get("pages", max(1, size_kb // 15 + 1))))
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
            file_base64 = body.get("file_base64")
            dest_file = self.orchestrator.config.PROCESSED_DIR / filename
            try:
                if file_base64:
                    dest_file.write_bytes(base64.b64decode(file_base64))
                else:
                    dest_file.write_text(content, encoding="utf-8", errors="replace")
            except Exception as e:
                logger.warning("Échec d'enregistrement physique du fichier: %s", e)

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
            self.orchestrator.index.clear()
            self._send_json({"status": "CLEARED"})

        else:
            self.send_error(404, "Endpoint non trouvé")

    def _handle_sse_stream(self) -> None:
        """Gère le streaming continu Server-Sent Events (SSE)."""
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Connection", "keep-alive")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()

        client_queue: queue.Queue = queue.Queue(maxsize=100)
        self.server.register_sse_client(client_queue)

        try:
            history = self.orchestrator.event_bus.get_history()
            for evt in history:
                payload = f"data: {json.dumps(evt)}\n\n".encode("utf-8")
                self.wfile.write(payload)
            self.wfile.flush()

            while getattr(self.server, "is_running", True):
                try:
                    event = client_queue.get(timeout=0.5)
                    payload = f"data: {json.dumps(event)}\n\n".encode("utf-8")
                    self.wfile.write(payload)
                    self.wfile.flush()
                except queue.Empty:
                    try:
                        self.wfile.write(b": keep-alive\n\n")
                        self.wfile.flush()
                    except (BrokenPipeError, ConnectionResetError):
                        break
        except (BrokenPipeError, ConnectionResetError):
            pass
        finally:
            self.server.unregister_sse_client(client_queue)

    def _read_json_body(self) -> dict:
        """Lit et désérialise le corps d'une requête HTTP POST."""
        content_length = int(self.headers.get("Content-Length", 0))
        if content_length > 0:
            raw_data = self.rfile.read(content_length).decode("utf-8", errors="replace")
            try:
                return json.loads(raw_data)
            except Exception:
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
        pass


class DashboardServer:
    """Wrapper démarrant et arrêtant le serveur web multi-threadé."""

    def __init__(self, host: str, port: int, orchestrator: Any) -> None:
        self.host = host
        self.port = port
        self.orchestrator = orchestrator
        self.server: Optional[ThreadedHTTPServer] = None
        self._thread: Optional[threading.Thread] = None
        self._sse_clients: set[queue.Queue] = set()
        self._sse_lock = threading.Lock()

    def start(self) -> None:
        """Démarre le serveur HTTP dans un thread dédié."""
        self.server = ThreadedHTTPServer((self.host, self.port), DashboardRequestHandler)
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
                    dead.append(q)
            for q in dead:
                self._sse_clients.discard(q)

    def _register_sse(self, q: queue.Queue) -> None:
        with self._sse_lock:
            self._sse_clients.add(q)

    def _unregister_sse(self, q: queue.Queue) -> None:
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
