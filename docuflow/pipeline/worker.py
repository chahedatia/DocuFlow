import multiprocessing as mp
import os
import time

from docuflow.pipeline.cpu_tasks import process_document_cpu_bound
from docuflow.models import WorkerState


class DocumentWorker(mp.Process):
    """Processus worker : prend des documents dans sa file et les traite."""

    def __init__(self, worker_id, task_queue, result_queue, telemetry_queue,
                 stop_event, ocr_iterations=150000):
        mp.Process.__init__(self, name="DocuWorker-" + str(worker_id), daemon=True)
        self.worker_id = worker_id
        self.task_queue = task_queue            # file d'entrée (documents à traiter)
        self.result_queue = result_queue        # file de sortie (résultats)
        self.telemetry_queue = telemetry_queue  # file d'état du worker
        self.stop_event = stop_event            # signal d'arrêt partagé
        self.ocr_iterations = ocr_iterations

    def envoyer_etat(self, state, current_doc_id=None, inc_tasks=False):
        """Envoie l'état du worker au superviseur."""
        self.telemetry_queue.put({
            "worker_id": self.worker_id,
            "pid": os.getpid(),
            "state": state.value,
            "current_doc_id": current_doc_id,
            "inc_tasks": inc_tasks,
            "timestamp": time.time(),
        })

    def run(self):
        self.envoyer_etat(WorkerState.IDLE)

        while not self.stop_event.is_set():
            # Si aucun document n'est en attente : signal de vie, puis pause
            if self.task_queue.empty():
                self.envoyer_etat(WorkerState.IDLE)
                time.sleep(0.2)
                continue

            task = self.task_queue.get()

            # None = signal de fin
            if task is None:
                break

            try:
                self.envoyer_etat(WorkerState.BUSY, current_doc_id=task.id)

                # Traitement lourd (calcul CPU) du document
                result = process_document_cpu_bound(
                    doc=task,
                    worker_id=self.worker_id,
                    iterations=self.ocr_iterations,
                )

                # Envoi du résultat au processus principal
                self.result_queue.put(result)
                self.envoyer_etat(WorkerState.IDLE, inc_tasks=True)

            except KeyboardInterrupt:
                break
            except Exception:
                # En cas d'erreur, on repasse à IDLE pour ne pas rester bloqué en BUSY
                self.envoyer_etat(WorkerState.IDLE)

        self.envoyer_etat(WorkerState.STOPPED)