"""Superviseur de processus pour le pool de workers DocuFlow.

Implémente le pattern Superviseur (inspiré d'Erlang/OTP) :
- Maintient un pool fixe de processus de calcul avec files d'entrée dédiées (isolation de panne).
- Surveille l'état de santé via file de télémétrie IPC et inspection de processus.
- Détecte les crashs (exit code non nul, SIGKILL) et relance automatiquement
  un worker de remplacement avec file IPC saine sans interruption de service.
"""

import logging
import multiprocessing as mp
import os
import queue
import signal
import threading
import time
from typing import Callable, Dict, List, Optional

from docuflow.config import DocuFlowConfig
from docuflow.models import Document, WorkerHealth, WorkerState
from docuflow.pipeline.worker import DocumentWorker

logger = logging.getLogger("DocuFlow.Supervisor")


class ProcessSupervisor:
    """Superviseur résilient avec isolation des files IPC par worker."""

    def __init__(
        self,
        config: DocuFlowConfig,
        on_event_callback: Optional[Callable[[str, dict], None]] = None,
    ) -> None:
        self.config = config
        # Fonction appelée à chaque événement important (démarrage, crash, résurrection)
        # pour prévenir le reste du système (bus d'événements, dashboard)
        self.on_event_callback = on_event_callback

        # Dictionnaire d'état interne protégé par un verrou
        # (lu par le dashboard, modifié par le thread de supervision)
        self.status_dict: Dict[int, dict] = {}
        self._status_lock = threading.Lock()

        # Files d'entrée dédiées par worker : évite la corruption de sémaphore en cas de SIGKILL
        # (si un processus meurt en tenant une file partagée, elle peut rester bloquée
         # pour tous les autres : une file par worker limite la panne à un seul)
        self.worker_queues: Dict[int, mp.Queue] = {}
        # Index du prochain worker à servir (distribution tournante)
        self._rr_index = 0
        self._dispatch_lock = threading.Lock()

        # File de sortie partagée pour les résultats
        self.result_queue: mp.Queue = mp.Queue()
        # File de télémétrie (état des workers : occupé, libre, document en cours...)
        self.telemetry_queue: mp.Queue = mp.Queue()

        # Événement d'arrêt global (partagé avec tous les processus workers)
        self.stop_event: mp.Event = mp.Event()

        # Dictionnaire des workers actifs : {worker_id: DocumentWorker}
        self.workers: Dict[int, DocumentWorker] = {}

        # Thread de supervision
        self._monitor_thread: Optional[threading.Thread] = None
        self._is_running = False
        self._lock = threading.Lock()

    def start(self) -> None:
        """Démarre le pool de workers et le thread de supervision."""
        with self._lock:
            if self._is_running:
                return
            self._is_running = True
            self.stop_event.clear()

            logger.info("Démarrage du Superviseur avec %d workers...", self.config.NUM_WORKERS)

            # Création des N processus workers
            for worker_id in range(self.config.NUM_WORKERS):
                self._spawn_worker(worker_id)

            # Démarrage du thread de surveillance
            self._monitor_thread = threading.Thread(
                target=self._supervision_loop,
                name="SupervisorMonitorThread",
                daemon=True,
            )
            self._monitor_thread.start()

    def _spawn_worker(self, worker_id: int, restarts: int = 0) -> DocumentWorker:
        """Instancie, initialise la télémétrie et démarre un nouveau worker avec file dédiée."""
        # Création d'une file d'entrée dédiée neuve pour ce worker (isolation stricte)
        # (lors d'une relance, l'ancienne file est remplacée par une file saine)
        task_q: mp.Queue = mp.Queue()
        self.worker_queues[worker_id] = task_q

        worker = DocumentWorker(
            worker_id=worker_id,
            task_queue=task_q,
            result_queue=self.result_queue,
            telemetry_queue=self.telemetry_queue,
            stop_event=self.stop_event,
            ocr_iterations=self.config.OCR_COMPLEXITY_ITERATIONS,
        )
        worker.start()
        self.workers[worker_id] = worker

        # Initialisation de la télémétrie locale
        # (on conserve le compteur de tâches terminées d'un éventuel worker précédent)
        with self._status_lock:
            self.status_dict[worker_id] = {
                "worker_id": worker_id,
                "pid": worker.pid,
                "state": WorkerState.STARTING.value,
                "tasks_completed": self.status_dict.get(worker_id, {}).get("tasks_completed", 0),
                "current_doc_id": None,
                "last_heartbeat": time.time(),
                "restarts_count": restarts,
            }

        logger.info("Worker #%d démarré (PID: %d)", worker_id, worker.pid)

        if self.on_event_callback:
            self.on_event_callback("WORKER_SPAWNED", {
                "worker_id": worker_id,
                "pid": worker.pid,
                "restarts": restarts,
            })

        return worker

    def _drain_telemetry(self) -> None:
        """Dépile les messages de télémétrie envoyés par les workers."""
        # Vide la file sans jamais bloquer (get_nowait) jusqu'à ce qu'elle soit vide
        while True:
            try:
                msg = self.telemetry_queue.get_nowait()
                wid = msg.get("worker_id")
                if wid is not None:
                    with self._status_lock:
                        if wid in self.status_dict:
                            curr = self.status_dict[wid]
                            # Un worker signale qu'il a terminé une tâche
                            if msg.get("inc_tasks"):
                                curr["tasks_completed"] = curr.get("tasks_completed", 0) + 1
                            curr["pid"] = msg.get("pid", curr.get("pid", 0))
                            curr["state"] = msg.get("state", curr.get("state"))
                            curr["current_doc_id"] = msg.get("current_doc_id")
                            curr["last_heartbeat"] = msg.get("timestamp", time.time())
            except (queue.Empty, ValueError, OSError):
                break

    def _supervision_loop(self) -> None:
        """Boucle de surveillance périodique de l'intégrité des workers."""
        while self._is_running and not self.stop_event.is_set():
            try:
                # 1. Mise à jour de l'état des workers à partir de la télémétrie
                self._drain_telemetry()

                # 2. Vérification de chaque worker
                for worker_id in list(self.workers.keys()):
                    worker = self.workers.get(worker_id)
                    if worker is None:
                        continue

                    # Détection : Le processus est-il mort ?
                    if not worker.is_alive():
                        exit_code = worker.exitcode
                        logger.warning(
                            "ALERTE: Worker #%d (PID %d) arrêté anormalement avec exitcode %s",
                            worker_id, worker.pid, exit_code
                        )

                        # Marque le worker comme planté et compte le redémarrage
                        with self._status_lock:
                            info = self.status_dict.get(worker_id, {})
                            restarts = info.get("restarts_count", 0) + 1
                            info["state"] = WorkerState.CRASHED.value

                        if self.on_event_callback:
                            self.on_event_callback("WORKER_CRASHED", {
                                "worker_id": worker_id,
                                "pid": worker.pid,
                                "exitcode": exit_code,
                                "restarts": restarts,
                            })

                        # Nettoyage de l'ancien worker (libère ses ressources système)
                        try:
                            worker.close()
                        except Exception:
                            pass

                        # Résurrection immédiate du worker avec file IPC neuve
                        logger.info("RÉSURRECTION: Création d'un nouveau worker pour le slot #%d...", worker_id)
                        new_worker = self._spawn_worker(worker_id, restarts=restarts)

                        if self.on_event_callback:
                            self.on_event_callback("WORKER_RESURRECTED", {
                                "worker_id": worker_id,
                                "new_pid": new_worker.pid,
                                "restarts": restarts,
                            })

                # Pause entre deux inspections
                time.sleep(self.config.SUPERVISOR_CHECK_INTERVAL)

            except Exception as exc:
                # Une erreur ne doit jamais arrêter la supervision
                logger.error("Erreur dans la boucle de supervision: %s", exc)
                time.sleep(0.5)

    def submit_document(self, document: Document) -> None:
        """Distribue un document vers la file d'entrée du worker le plus disponible."""
        with self._dispatch_lock:
            # Distribution Round-Robin
            # (chacun son tour : worker 0, 1, 2, ..., puis retour au worker 0)
            target_id = self._rr_index % self.config.NUM_WORKERS
            self._rr_index += 1

            q = self.worker_queues.get(target_id)
            if q is not None:
                q.put(document)
            else:
                # Fallback sur le premier worker disponible
                for fallback_q in self.worker_queues.values():
                    fallback_q.put(document)
                    break

    def get_workers_telemetry(self) -> List[WorkerHealth]:
        """Extrait la télémétrie de l'ensemble des workers."""
        self._drain_telemetry()
        telemetry_list: List[WorkerHealth] = []
        with self._status_lock:
            for worker_id in range(self.config.NUM_WORKERS):
                info = self.status_dict.get(worker_id, {})
                if info:
                    worker_obj = self.workers.get(worker_id)
                    # is_alive peut lever une erreur si le processus a été fermé
                    try:
                        alive = worker_obj.is_alive() if worker_obj else False
                    except (ValueError, Exception):
                        alive = False
                    pid = worker_obj.pid if (worker_obj and alive) else info.get("pid", 0)
                    state_str = info.get("state", WorkerState.IDLE.value)
                    try:
                        state_enum = WorkerState(state_str)
                    except ValueError:
                        state_enum = WorkerState.IDLE

                    # Objet envoyé au dashboard pour le tableau des workers
                    telemetry_list.append(WorkerHealth(
                        worker_id=worker_id,
                        pid=pid,
                        state=state_enum,
                        tasks_completed=info.get("tasks_completed", 0),
                        current_doc_id=info.get("current_doc_id"),
                        last_heartbeat=info.get("last_heartbeat", 0.0),
                        restarts_count=info.get("restarts_count", 0),
                    ))
        return telemetry_list

    def simulate_worker_crash(self, worker_id: int) -> bool:
        """Force l'arrêt brutal d'un worker pour tester la résilience en direct."""
        worker = self.workers.get(worker_id)
        if worker and worker.is_alive():
            logger.info("Démonstration : Envoi de SIGKILL au worker #%d (PID %d)", worker_id, worker.pid)
            try:
                # SIGKILL : arrêt immédiat, impossible à intercepter par le processus
                os.kill(worker.pid, signal.SIGKILL)
                return True
            except ProcessLookupError:
                return False
        return False

    def stop(self) -> None:
        """Arrêt propre et ordonné de l'ensemble du sous-système de calcul."""
        with self._lock:
            if not self._is_running:
                return
            logger.info("Arrêt ordonné du Superviseur et des workers...")
            self._is_running = False
            self.stop_event.set()

            # Envoi de sentinelles d'arrêt dans chaque file
            # (None = "plus de travail", pour réveiller les workers en attente)
            for q in self.worker_queues.values():
                try:
                    q.put_nowait(None)
                except Exception:
                    pass

            # Attente de terminaison des workers
            for worker_id, worker in self.workers.items():
                if worker.is_alive():
                    worker.join(timeout=1.0)
                    # Si le worker ne s'arrête pas dans la seconde, on le force
                    if worker.is_alive():
                        logger.warning("Forçage de l'arrêt pour worker #%d (PID %d)", worker_id, worker.pid)
                        worker.terminate()
                        worker.join(timeout=0.5)

            logger.info("Superviseur arrêté avec succès.")