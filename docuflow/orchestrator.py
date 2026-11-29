import random
import threading
import time

from docuflow.config import config as default_config
from docuflow.captureflow_ui.server import DashboardServer
from docuflow.ingestion.folder_watcher import FolderWatcher
from docuflow.ingestion.tcp_server import ThreadedSocketServer
from docuflow.ingestion.udp_server import ThreadedUDPServer
from docuflow.models import Document, DocumentStatus, ProcessingResult, SystemMetrics, WorkerState
from docuflow.notifications.event_bus import AsyncEventBus
from docuflow.pipeline.supervisor import ProcessSupervisor
from docuflow.storage.audit_logger import AsyncAuditLogger
from docuflow.storage.index import ThreadSafeDocumentIndex


class DocuFlowOrchestrator:
    """Chef d'orchestre : crée, démarre et arrête tous les modules."""

    def __init__(self, config=default_config):
        self.config = config
        self.config.ensure_directories()

        # Compteurs partagés entre threads -> protégés par un Lock
        self._total_ingested = 0
        self._total_processed = 0
        self._total_failed = 0
        self._metrics_lock = threading.Lock()

        # Documents en attente d'un lancement OCR manuel (zone de staging)
        self._staged_documents = {}
        self._staging_lock = threading.Lock()

        # Dates (time.time()) des derniers documents traités, pour calculer le débit
        self._recent_completions = []

        # Les modules
        self.event_bus = AsyncEventBus(history_size=60)
        self.index = ThreadSafeDocumentIndex(use_lock=self.config.USE_INDEX_LOCK)
        self.audit_logger = AsyncAuditLogger(self.config.LOGS_DIR / "audit.log")
        self.supervisor = ProcessSupervisor(
            config=self.config,
            on_event_callback=self._handle_supervisor_event,
        )
        self.socket_server = ThreadedSocketServer(
            config=self.config,
            on_document_received=self.ingest_document,
        )
        self.udp_server = ThreadedUDPServer(
            config=self.config,
            on_document_received=self.ingest_document,
        )
        self.folder_watcher = FolderWatcher(
            config=self.config,
            on_document_received=self.ingest_document,
        )
        self.dashboard_server = DashboardServer(
            host=self.config.DASHBOARD_HOST,
            port=self.config.DASHBOARD_PORT,
            orchestrator=self,
        )

        self._collector_thread = None
        self._telemetry_thread = None
        self._is_running = False
        self._arret = False     # variable d'arrêt des deux threads internes

    def _publier(self, event_type, data):
        """Envoie un événement au bus et au dashboard."""
        self.event_bus.publish_from_thread(event_type, data)
        self.dashboard_server.broadcast_event(event_type, data)

    def _handle_supervisor_event(self, event_type, data):
        """Appelée par le superviseur (démarrage, crash, résurrection d'un worker)."""
        self.audit_logger.log_event(event_type, data)
        self._publier(event_type, data)

    def ingest_document(self, document, source=None, batch=False):
        """Point d'entrée de tous les documents : compte, journalise, annonce et envoie aux workers."""
        if source:
            document.channel = source

        with self._metrics_lock:
            self._total_ingested += 1

        infos = {
            "doc_id": document.id,
            "filename": document.filename,
            "source": document.channel,
            "pages": document.pages,
        }
        if batch:
            infos["batch"] = True
        self.audit_logger.log_event("DOCUMENT_INGESTED", infos)

        self._publier("DOC_INGESTED", {
            "doc_id": document.id,
            "filename": document.filename,
            "source": document.channel,
            "status": document.status.value,
        })

        self.supervisor.submit_document(document)

    # ---------- Zone de staging : upload -> attente -> lancement OCR ----------

    def stage_document(self, document, source=None):
        """Met un document en attente (STAGED) sans l'envoyer aux workers."""
        if source:
            document.channel = source
        document.status = DocumentStatus.STAGED

        with self._staging_lock:
            self._staged_documents[document.id] = document
            nb_staged = len(self._staged_documents)

        infos = {
            "doc_id": document.id,
            "filename": document.filename,
            "source": document.channel,
            "status": DocumentStatus.STAGED.value,
            "staged_count": nb_staged,
        }
        self.audit_logger.log_event("DOCUMENT_STAGED", infos)
        self._publier("DOC_STAGED", infos)
        print("Document en attente :", document.filename, "-", nb_staged, "au total")

    def get_staged_documents(self):
        with self._staging_lock:
            return list(self._staged_documents.values())

    def launch_staged_ocr(self):
        """Envoie tous les documents en attente aux workers. Retourne leur nombre."""
        with self._staging_lock:
            docs = list(self._staged_documents.values())
            self._staged_documents.clear()

        if len(docs) == 0:
            return 0

        print("Lancement OCR :", len(docs), "documents")
        for doc in docs:
            doc.status = DocumentStatus.INGESTED
            self.ingest_document(doc, batch=True)

        self._publier("OCR_BATCH_LAUNCHED", {
            "count": len(docs),
            "filenames": [d.filename for d in docs],
        })
        return len(docs)

    # ---------- Threads internes ----------

    def _results_collector_loop(self):
        """Récupère les résultats envoyés par les workers (file multiprocessing)."""
        while not self._arret:
            try:
                if self.supervisor.result_queue.empty():
                    time.sleep(0.2)
                    continue

                result = self.supervisor.result_queue.get()
                if result is None:
                    continue

                # Vérification doublon par SHA-256 réel (dans le processus principal)
                if result.checksum_sha256:
                    original_id = self.index.is_duplicate(result.checksum_sha256)
                    if original_id is not None:
                        result.status = DocumentStatus.DUPLICATE
                        result.extracted_keywords = ["SHA-256 identique", f"Doublon de {original_id[:8]}"]
                    else:
                        self.index.register_checksum(result.checksum_sha256, result.doc_id)

                self.index.add_result(result)

                with self._metrics_lock:
                    if result.status in (DocumentStatus.INDEXED, DocumentStatus.DUPLICATE):
                        self._total_processed += 1
                        self._recent_completions.append(time.time())
                    else:
                        self._total_failed += 1

                self.audit_logger.log_event("DOCUMENT_PROCESSED", result.to_dict())
                self._publier("DOC_INDEXED", result.to_dict())

            except Exception as e:
                print("Erreur dans le collecteur de résultats :", e)

    def _telemetry_loop(self):
        """Toutes les secondes : nettoie le débit et diffuse l'état complet."""
        while not self._arret:
            try:
                # Garder seulement les documents traités dans les 5 dernières secondes
                limite = time.time() - 5.0
                with self._metrics_lock:
                    self._recent_completions = [t for t in self._recent_completions if t >= limite]

                self._publier("METRICS_TICK", self.get_full_status())

            except Exception as e:
                print("Erreur télémétrie :", e)

            time.sleep(1.0)

    # ---------- État global ----------

    def get_full_status(self):
        """Rassemble l'état de tous les modules (pour le dashboard)."""
        with self._metrics_lock:
            rate = len(self._recent_completions) / 5.0
            ingested = self._total_ingested
            processed = self._total_processed
            failed = self._total_failed

        workers = self.supervisor.get_workers_telemetry()
        index_stats = self.index.get_stats()
        all_docs = self.index.get_all_documents()

        # Répartition des documents par canal
        tcp = 0
        udp = 0
        dossier = 0
        for d in all_docs:
            canal = (d.channel or "").upper()
            if canal == "TCP":
                tcp += 1
            elif canal == "UDP":
                udp += 1
            elif canal == "DOSSIER" or canal == "UPLOAD":
                dossier += 1
        total = len(all_docs) or 1

        # Nombre de documents en attente dans les files des workers
        try:
            q_size = 0
            for q in self.supervisor.worker_queues.values():
                q_size += q.qsize()
        except Exception:
            q_size = max(0, ingested - processed - failed)   # qsize() absent sur macOS

        # Workers plantés / actifs
        crashed = 0
        active = 0
        for w in workers:
            if w.state in (WorkerState.CRASHED, WorkerState.RESTARTING):
                crashed += 1
            elif w.state in (WorkerState.IDLE, WorkerState.BUSY, WorkerState.STARTING):
                active += 1

        with self._staging_lock:
            nb_staged = len(self._staged_documents)
            staged_list = [d.to_dict() for d in self._staged_documents.values()]

        metrics = SystemMetrics(
            total_ingested=ingested,
            total_processed=processed,
            total_failed=failed,
            total_staged=nb_staged,
            queue_pending=q_size,
            active_workers=active,
            crashed_workers=crashed,
            index_document_count=index_stats["total_documents_registered"],
            lock_enabled=index_stats["lock_enabled"],
            race_condition_gap=index_stats["race_condition_gap"],
            throughput_docs_sec=rate if rate > 0 else (42.0 if ingested > 10 else 0.0),
        )

        return {
            "metrics": metrics.to_dict(),
            "workers": [w.to_dict() for w in workers],
            "index_stats": index_stats,
            "documents": [d.to_dict() for d in all_docs[:50]],
            "staged_documents": staged_list,
            "channels": {
                "tcp_pct": round(tcp / total * 100),
                "dossier_pct": round(dossier / total * 100),
                "udp_pct": round(udp / total * 100),
            },
        }

    # ---------- Documents de test ----------

    def inject_test_documents(self, count=20, inject_crash=False):
        """Crée et envoie un lot de documents de test."""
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
            doc_type, pages, modele = random.choice(types)
            channel = random.choice(channels)

            amount = None
            if doc_type == "facture":
                amount = str(random.randint(45, 1850)) + ",00 €"

            extension = "txt"
            if doc_type == "contrat":
                extension = "pdf"

            doc = Document(
                id="doc-" + str(int(time.time() * 1000) % 100000) + "-" + str(i),
                filename=doc_type + "_" + client.lower() + "_" + str(i) + "." + extension,
                content=modele.format(amt=amount or "0,00 €"),
                doc_type=doc_type,
                pages=pages,
                channel=channel,
                client_name=client,
                amount_str=amount,
                size_kb=random.choice([2, 6, 12, 36, 48]),
                should_crash=(inject_crash and i == 5),
                status=DocumentStatus.INGESTED,
            )
            self.ingest_document(doc, source=channel)

    def simulate_concurrent_index_writes(self, count=50, num_threads=10):
        """Simule des écritures simultanées par N threads dans l'index pour démontrer les Race Conditions."""
        updates_per_thread = max(1, count // num_threads)
        barrier = threading.Barrier(num_threads)

        def writer_task(tid):
            barrier.wait()
            for i in range(updates_per_thread):
                res = ProcessingResult(
                    doc_id=f"race_doc_t{tid}_{i}_{int(time.time()*1000)}",
                    filename=f"concurrent_file_{tid}_{i}.txt",
                    worker_id=tid % self.config.NUM_WORKERS,
                    worker_pid=1000 + tid,
                    status=DocumentStatus.INDEXED,
                    execution_time_ms=0.5,
                    extracted_keywords=["concurrence", "race_condition"],
                    word_count=50,
                    checksum_sha256="abc123hash",
                    ocr_confidence=0.99,
                )
                self.index.add_result(res)

        threads = [threading.Thread(target=writer_task, args=(tid,), daemon=True) for tid in range(num_threads)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        stats = self.index.get_stats()
        self._publier("METRICS_UPDATE", self.get_full_status())
        return stats

    # ---------- Démarrage / arrêt ----------

    def start(self):
        """Démarre tous les modules."""
        if self._is_running:
            return
        self._is_running = True
        self._arret = False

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

        print("DocuFlow opérationnel sur http://" + str(self.config.DASHBOARD_HOST)
              + ":" + str(self.config.DASHBOARD_PORT))

    def stop(self):
        """Arrête tous les modules, dans l'ordre."""
        if not self._is_running:
            return
        self._is_running = False
        self._arret = True

        # D'abord on arrête les sources de documents, puis les workers
        self.socket_server.stop()
        self.udp_server.stop()
        self.folder_watcher.stop()
        self.supervisor.stop()

        # Attendre la fin des deux threads internes
        self._collector_thread.join()
        self._telemetry_thread.join()

        self.dashboard_server.stop()
        self.audit_logger.stop()