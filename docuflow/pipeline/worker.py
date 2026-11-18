"""Processus Worker pour le traitement parallèle des documents.

Chaque worker s'exécute dans un processus OS distinct, totalement exempt
de l'impact du GIL Python. Il consomme les tâches depuis une file IPC
et transmet les résultats et sa télémétrie via des files IPC.
"""

import multiprocessing as mp
import os
import time
from typing import Optional

from docuflow.models import Document, WorkerState
from docuflow.pipeline.cpu_tasks import process_document_cpu_bound


class DocumentWorker(mp.Process):
    """Worker autonome opérant dans son propre espace d'adressage mémoire."""

    def __init__(
        self,
        worker_id: int,
        task_queue: mp.Queue,
        result_queue: mp.Queue,
        telemetry_queue: mp.Queue,
        stop_event: mp.Event,
        ocr_iterations: int = 150_000,
    ) -> None:
        super().__init__(name=f"DocuWorker-{worker_id}", daemon=True)
        self.worker_id = worker_id
        self.task_queue = task_queue
        self.result_queue = result_queue
        self.telemetry_queue = telemetry_queue
        self.stop_event = stop_event
        self.ocr_iterations = ocr_iterations

    def _send_telemetry(
        self,
        state: WorkerState,
        current_doc_id: Optional[str] = None,
        inc_tasks: bool = False,
    ) -> None:
        """Transmet l'état du worker vers le superviseur via la file IPC."""
        try:
            self.telemetry_queue.put_nowait({
                "worker_id": self.worker_id,
                "pid": os.getpid(),
                "state": state.value,
                "current_doc_id": current_doc_id,
                "inc_tasks": inc_tasks,
                "timestamp": time.time(),
            })
        except Exception:
            pass

    def run(self) -> None:
        """Boucle principale d'exécution du worker."""
        pid = os.getpid()
        self._send_telemetry(WorkerState.IDLE)

        while not self.stop_event.is_set():
            try:
                # Polling non bloquant avec timeout pour vérifier le stop_event et émettre le heartbeat
                try:
                    task: Document = self.task_queue.get(timeout=0.2)
                except Exception:
                    # Timeout d'attente : mise à jour du heartbeat
                    self._send_telemetry(WorkerState.IDLE)
                    continue

                # Signal d'arrêt sentinelle
                if task is None:
                    break

                # Tâche reçue : passage à l'état BUSY
                self._send_telemetry(WorkerState.BUSY, current_doc_id=task.id)

                # Calcul CPU intensif
                result = process_document_cpu_bound(
                    doc=task,
                    worker_id=self.worker_id,
                    iterations=self.ocr_iterations,
                )

                # Envoi du résultat vers l'index et l'audit
                self.result_queue.put(result)

                # Fin de tâche : retour à l'état IDLE
                self._send_telemetry(WorkerState.IDLE, inc_tasks=True)

            except KeyboardInterrupt:
                break
            except Exception:
                # Erreur non fatale dans le cycle
                self._send_telemetry(WorkerState.IDLE)

        # Nettoyage à l'arrêt
        self._send_telemetry(WorkerState.STOPPED)
