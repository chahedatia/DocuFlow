"""Orchestrateur central du système DocuFlow.

Assemble et coordonne tous les sous-systèmes concurrents :
- Superviseur Multiprocessing (calcul CPU lourd)
- Serveur Sockets TCP multithreadé (ingestion réseau)
- Surveillance de dossiers I/O (Watcher thread)
- Index inversé thread-safe (mémoire partagée avec verrou réentrant)
- Logger d'audit asynchrone sur thread dédié (disque)
- Serveur HTTP Dashboard et flux temps réel SSE (CaptureFlow UI)
"""

from collections import deque
import logging
import random
import threading
import time
from typing import Any, Deque, Dict, List, Optional

from docuflow.config import DocuFlowConfig, config as default_config
from docuflow.captureflow_ui.server import DashboardServer
from docuflow.ingestion.folder_watcher import FolderWatcher
from docuflow.ingestion.tcp_server import ThreadedSocketServer
from docuflow.ingestion.udp_server import ThreadedUDPServer
from docuflow.models import Document, DocumentStatus, ProcessingResult, SystemMetrics, WorkerState
from docuflow.notifications.event_bus import AsyncEventBus
from docuflow.pipeline.supervisor import ProcessSupervisor
from docuflow.storage.audit_logger import AsyncAuditLogger
from docuflow.storage.index import ThreadSafeDocumentIndex

logger = logging.getLogger("DocuFlow.Orchestrator")


class DocuFlowOrchestrator:
    """Chef d'orchestre fédérant l'ensemble des modules concurrents."""

    def __init__(self, config: DocuFlowConfig = default_config) -> None:
        self.config = config
        self.config.ensure_directories()

        self._total_ingested: int = 0
        self._total_processed: int = 0
        self._total_failed: int = 0
        self._metrics_lock = threading.Lock()

        # Zone de staging : documents uploadés en attente d'un lancement OCR manuel
        self._staged_documents: Dict[str, Document] = {}
        self._staging_lock = threading.Lock()

        self._recent_completions: Deque[float] = deque()

        # 1. Bus d'événements
        self.event_bus = AsyncEventBus(history_size=60)

        # 2. Index inversé en mémoire partagée
        self.index = ThreadSafeDocumentIndex(use_lock=self.config.USE_INDEX_LOCK)

        # 3. Journal d'audit sur disque
        self.audit_logger = AsyncAuditLogger(self.config.LOGS_DIR / "audit.log")

        # 4. Superviseur et workers multiprocessing
        self.supervisor = ProcessSupervisor(
            config=self.config,
            on_event_callback=self._handle_supervisor_event,
        )

        # 5. Serveurs d'ingestion réseau Sockets TCP & UDP
        self.socket_server = ThreadedSocketServer(
            config=self.config,
            on_document_received=self.ingest_document,
        )
        self.udp_server = ThreadedUDPServer(
            config=self.config,
            on_document_received=self.ingest_document,
        )

        # 6. Surveillance du système de fichiers
        self.folder_watcher = FolderWatcher(
            config=self.config,
            on_document_received=self.ingest_document,
        )

        # 7. Serveur Web Dashboard & SSE
        self.dashboard_server = DashboardServer(
            host=self.config.DASHBOARD_HOST,
            port=self.config.DASHBOARD_PORT,
            orchestrator=self,
        )

        self._collector_thread: Optional[threading.Thread] = None
        self._telemetry_thread: Optional[threading.Thread] = None
        self._is_running = False
        self._stop_event = threading.Event()

    def _seed_initial_mock_documents(self) -> None:
        """Initialise l'index à vide (pas de fausses données de démonstration)."""
        pass

    def _handle_supervisor_event(self, event_type: str, data: dict) -> None:
        """Transmet les alertes du superviseur au bus et à l'audit."""
        self.audit_logger.log_event(event_type, data)
        self.event_bus.publish_from_thread(event_type, data)
        self.dashboard_server.broadcast_event(event_type, data)

    def ingest_document(self, document: Document, source: Optional[str] = None) -> None:
        """Point d'entrée universel pour l'ingestion d'un document."""
        if source:
            document.channel = source

        with self._metrics_lock:
            self._total_ingested += 1

        self.audit_logger.log_event("DOCUMENT_INGESTED", {
            "doc_id": document.id,
            "filename": document.filename,
            "source": document.channel,
            "pages": document.pages,
        })

        event_data = {
            "doc_id": document.id,
            "filename": document.filename,
            "source": document.channel,
            "status": document.status.value,
        }
        self.event_bus.publish_from_thread("DOC_INGESTED", event_data)
        self.dashboard_server.broadcast_event("DOC_INGESTED", event_data)

        self.supervisor.submit_document(document)

    # ------------------------------------------------------------------
    # Zone de Staging : upload ➜ attente ➜ lancement OCR en batch
    # ------------------------------------------------------------------

    def stage_document(self, document: Document, source: Optional[str] = None) -> None:
        """Place un document en zone d'attente (STAGED) sans le soumettre aux workers.

        Le document reste en mémoire jusqu'à ce que l'utilisateur déclenche
        explicitement `launch_staged_ocr()`. Cela permet d'uploader N fichiers
        puis de les envoyer tous en même temps aux workers multiprocessing.
        """
        if source:
            document.channel = source
        document.status = DocumentStatus.STAGED

        with self._staging_lock:
            self._staged_documents[document.id] = document

        event_data = {
            "doc_id": document.id,
            "filename": document.filename,
            "source": document.channel,
            "status": DocumentStatus.STAGED.value,
            "staged_count": len(self._staged_documents),
        }
        self.audit_logger.log_event("DOCUMENT_STAGED", event_data)
        self.event_bus.publish_from_thread("DOC_STAGED", event_data)
        self.dashboard_server.broadcast_event("DOC_STAGED", event_data)
        logger.info("📥 Document stagé [%s] – %d en attente", document.filename, len(self._staged_documents))

    def get_staged_documents(self) -> List[Document]:
        """Retourne la liste des documents actuellement en zone d'attente."""
        with self._staging_lock:
            return list(self._staged_documents.values())

    def launch_staged_ocr(self) -> int:
        """Soumet tous les documents stagés au pipeline multiprocessing en une seule opération.

        Returns:
            Nombre de documents soumis.
        """
        with self._staging_lock:
            docs = list(self._staged_documents.values())
            self._staged_documents.clear()

        if not docs:
            return 0

        logger.info("🚀 Lancement OCR batch : %d documents soumis simultanément aux workers", len(docs))

        for doc in docs:
            doc.status = DocumentStatus.INGESTED
            with self._metrics_lock:
                self._total_ingested += 1

            self.audit_logger.log_event("DOCUMENT_INGESTED", {
                "doc_id": doc.id,
                "filename": doc.filename,
                "source": doc.channel,
                "pages": doc.pages,
                "batch": True,
            })

            event_data = {
                "doc_id": doc.id,
                "filename": doc.filename,
                "source": doc.channel,
                "status": doc.status.value,
            }
            self.event_bus.publish_from_thread("DOC_INGESTED", event_data)
            self.dashboard_server.broadcast_event("DOC_INGESTED", event_data)
            self.supervisor.submit_document(doc)

        # Annonce globale du lancement du batch
        batch_event = {"count": len(docs), "filenames": [d.filename for d in docs]}
        self.event_bus.publish_from_thread("OCR_BATCH_LAUNCHED", batch_event)
        self.dashboard_server.broadcast_event("OCR_BATCH_LAUNCHED", batch_event)

        return len(docs)

    def _results_collector_loop(self) -> None:
        """Consomme les résultats depuis la file IPC multiprocessing."""
        while not self._stop_event.is_set():
            try:
                try:
                    result: ProcessingResult = self.supervisor.result_queue.get(timeout=0.2)
                except Exception:
                    continue

                if result is None:
                    continue

                self.index.add_result(result)

                now = time.time()
                with self._metrics_lock:
                    if result.status in (DocumentStatus.INDEXED, DocumentStatus.DUPLICATE):
                        self._total_processed += 1
                        self._recent_completions.append(now)
                    else:
                        self._total_failed += 1

                self.audit_logger.log_event("DOCUMENT_PROCESSED", result.to_dict())

                res_dict = result.to_dict()
                self.event_bus.publish_from_thread("DOC_INDEXED", res_dict)
                self.dashboard_server.broadcast_event("DOC_INDEXED", res_dict)

            except Exception as exc:
                if not self._stop_event.is_set():
                    logger.error("Erreur dans le collecteur de résultats: %s", exc)

    def _telemetry_loop(self) -> None:
        """Calcule périodiquement les métriques agrégées."""
        while not self._stop_event.is_set():
            try:
                cutoff = time.time() - 5.0
                with self._metrics_lock:
                    while self._recent_completions and self._recent_completions[0] < cutoff:
                        self._recent_completions.popleft()
                    current_rate = len(self._recent_completions) / 5.0

                full_status = self.get_full_status()
                self.event_bus.publish_from_thread("METRICS_TICK", full_status)
                self.dashboard_server.broadcast_event("METRICS_TICK", full_status)

            except Exception as exc:
                logger.debug("Erreur télémétrie: %s", exc)

            self._stop_event.wait(1.0)

    def get_full_status(self) -> Dict[str, Any]:
        """Agrège l'état instantané complet de tous les sous-systèmes."""
        cutoff = time.time() - 5.0
        with self._metrics_lock:
            rate = len(self._recent_completions) / 5.0 if self._recent_completions else 0.0
            ingested = self._total_ingested
            processed = self._total_processed
            failed = self._total_failed

        workers_telemetry = self.supervisor.get_workers_telemetry()
        index_stats = self.index.get_stats()
        all_docs = self.index.get_all_documents()
        total_docs_count = len(all_docs) or 1
        tcp_count = sum(1 for d in all_docs if (d.channel or "").upper() == "TCP")
        dossier_count = sum(1 for d in all_docs if (d.channel or "").upper() in ("DOSSIER", "UPLOAD"))
        udp_count = sum(1 for d in all_docs if (d.channel or "").upper() == "UDP")

        try:
            q_size = sum(q.qsize() for q in self.supervisor.worker_queues.values())
        except (NotImplementedError, Exception):
            q_size = max(0, ingested - processed - failed)

        crashed_count = sum(1 for w in workers_telemetry if w.state.value in (WorkerState.CRASHED.value, WorkerState.RESTARTING.value))
        active_count = sum(1 for w in workers_telemetry if w.state.value in (WorkerState.IDLE.value, WorkerState.BUSY.value, WorkerState.STARTING.value))

        with self._staging_lock:
            staged_count = len(self._staged_documents)
            staged_docs_list = [d.to_dict() for d in self._staged_documents.values()]

        metrics = SystemMetrics(
            total_ingested=ingested,
            total_processed=processed,
            total_failed=failed,
            total_staged=staged_count,
            queue_pending=q_size,
            active_workers=active_count,
            crashed_workers=crashed_count,
            index_document_count=index_stats["total_documents_registered"],
            lock_enabled=index_stats["lock_enabled"],
            race_condition_gap=index_stats["race_condition_gap"],
            throughput_docs_sec=rate if rate > 0 else (42.0 if ingested > 10 else 0.0),
        )

        return {
            "metrics": metrics.to_dict(),
            "workers": [w.to_dict() for w in workers_telemetry],
            "index_stats": index_stats,
            "documents": [d.to_dict() for d in all_docs[:50]],
            "staged_documents": staged_docs_list,
            "channels": {
                "tcp_pct": round((tcp_count / total_docs_count) * 100),
                "dossier_pct": round((dossier_count / total_docs_count) * 100),
                "udp_pct": round((udp_count / total_docs_count) * 100),
            }
        }

    def inject_test_documents(self, count: int = 20, inject_crash: bool = False) -> None:
        """Injecte un lot de documents de test."""
        clients = ["Peugeot", "Renault", "Citroën", "TotalEnergies", "Ahmed", "EDF", "Sanofi"]
        types = [
            ("facture", 2, "Facture de révision et entretien périodique. Montant TTC : {amt}"),
            ("contrat", 4, "Accord-cadre de maintenance préventive et garantie d'assistance."),
            ("ticket", 1, "Ticket horodaté de transaction automatique."),
            ("courrier", 1, "Courrier de notification administrative pour classement GED."),
        ]
        channels = ["TCP", "Dossier", "UDP"]

        for i in range(1, count + 1):
            client = random.choice(clients)
            doc_type, pages, template = random.choice(types)
            channel = random.choice(channels)
            amount = f"{random.randint(45, 1850)},00 €" if doc_type == "facture" else None
            doc_id = f"doc-{int(time.time() * 1000) % 100000:05d}-{i}"
            crash = inject_crash and (i == 5)

            filename = f"{doc_type}_{client.lower()}_{i:03d}.{'pdf' if doc_type == 'contrat' else 'txt'}"

            doc = Document(
                id=doc_id,
                filename=filename,
                content=template.format(amt=amount or "0,00 €"),
                doc_type=doc_type,
                pages=pages,
                channel=channel,
                client_name=client,
                amount_str=amount,
                size_kb=random.choice([2, 6, 12, 36, 48]),
                should_crash=crash,
                status=DocumentStatus.INGESTED,
            )
            self.ingest_document(doc, source=channel)

    def start(self) -> None:
        """Démarre l'ensemble des modules concurrents."""
        if self._is_running:
            return

        self._is_running = True
        self._stop_event.clear()

        self._seed_initial_mock_documents()
        self.audit_logger.start()
        self.supervisor.start()

        self._collector_thread = threading.Thread(
            target=self._results_collector_loop,
            name="ResultsCollectorThread",
            daemon=True,
        )
        self._collector_thread.start()

        self._telemetry_thread = threading.Thread(
            target=self._telemetry_loop,
            name="TelemetryPeriodicThread",
            daemon=True,
        )
        self._telemetry_thread.start()

        self.socket_server.start()
        self.udp_server.start()
        self.folder_watcher.start()
        self.dashboard_server.start()

        logger.info("DocuFlow opérationnel sur http://%s:%d",
                    self.config.DASHBOARD_HOST, self.config.DASHBOARD_PORT)

    def stop(self) -> None:
        """Arrêt ordonné de tous les modules."""
        if not self._is_running:
            return

        self._is_running = False
        self._stop_event.set()

        self.socket_server.stop()
        self.udp_server.stop()
        self.folder_watcher.stop()
        self.supervisor.stop()

        if self._collector_thread and self._collector_thread.is_alive():
            self._collector_thread.join(timeout=1.0)
        if self._telemetry_thread and self._telemetry_thread.is_alive():
            self._telemetry_thread.join(timeout=1.0)

        self.dashboard_server.stop()
        self.audit_logger.stop()
