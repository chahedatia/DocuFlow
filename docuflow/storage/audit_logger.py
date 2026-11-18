"""Journalisation d'audit asynchrone sur thread dédié (Pattern Producteur-Consommateur).

Isole les écritures disque bloquantes (I/O) du flux de traitement principal.
Les threads de traitement déposent les événements dans une file thread-safe (queue.Queue),
et un thread dédié d'écriture les enregistre de façon ordonnée sans risque de corruption.
"""

from datetime import datetime
import json
import logging
from pathlib import Path
import queue
import threading
from typing import Any, Dict, Optional

logger = logging.getLogger("DocuFlow.AuditLogger")


class AsyncAuditLogger:
    """Consommateur d'audit écrivant de manière séquentielle sur disque."""

    def __init__(self, log_file_path: Path) -> None:
        self.log_file_path = log_file_path
        self._queue: queue.Queue = queue.Queue(maxsize=10_000)
        self._stop_event = threading.Event()
        self._worker_thread: Optional[threading.Thread] = None
        self._file_handle = None

    def start(self) -> None:
        """Démarre le thread d'écriture d'audit."""
        if self._worker_thread and self._worker_thread.is_alive():
            return

        self.log_file_path.parent.mkdir(parents=True, exist_ok=True)
        # Ouverture en mode append avec encodage UTF-8
        self._file_handle = open(self.log_file_path, "a", encoding="utf-8")
        self._stop_event.clear()

        self._worker_thread = threading.Thread(
            target=self._writer_loop,
            name="AuditDiskWriterThread",
            daemon=True,
        )
        self._worker_thread.start()
        logger.info("Thread d'audit disque démarré (%s)", self.log_file_path)

    def log_event(self, event_type: str, details: Dict[str, Any]) -> None:
        """Dépose un événement dans la file d'audit de façon non bloquante."""
        entry = {
            "timestamp": datetime.now().isoformat(),
            "event": event_type,
            "details": details,
        }
        try:
            self._queue.put_nowait(entry)
        except queue.Full:
            logger.warning("File d'audit saturée, événement abandonné: %s", event_type)

    def _writer_loop(self) -> None:
        """Boucle de consommation et d'écriture des entrées d'audit."""
        while not self._stop_event.is_set() or not self._queue.empty():
            try:
                entry = self._queue.get(timeout=0.2)
                if entry is None:
                    # Sentinelle d'arrêt
                    self._queue.task_done()
                    break

                line = json.dumps(entry, ensure_ascii=False) + "\n"
                if self._file_handle:
                    self._file_handle.write(line)
                    self._file_handle.flush()
                self._queue.task_done()

            except queue.Empty:
                continue
            except Exception as exc:
                logger.error("Erreur d'écriture d'audit: %s", exc)

    def stop(self) -> None:
        """Arrêt ordonné : vide la file avant de clore le descripteur de fichier."""
        if not self._worker_thread or not self._worker_thread.is_alive():
            return

        logger.info("Fermeture du thread d'audit disque...")
        self._stop_event.set()
        # Envoi de la sentinelle pour débloquer le get()
        try:
            self._queue.put_nowait(None)
        except queue.Full:
            pass

        self._worker_thread.join(timeout=2.0)

        if self._file_handle and not self._file_handle.closed:
            self._file_handle.flush()
            self._file_handle.close()

        logger.info("Journal d'audit fermé proprement.")
