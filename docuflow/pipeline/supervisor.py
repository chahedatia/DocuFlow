import multiprocessing as mp
import threading
import time

from docuflow.models import WorkerHealth, WorkerState
from docuflow.pipeline.worker import DocumentWorker


class ProcessSupervisor:
    """Superviseur : un pool de processus workers, chacun avec sa propre file (Queue)."""

    def __init__(self, config, on_event_callback=None):
        self.config = config
        # Fonction appelée à chaque événement (démarrage, crash, résurrection)
        self.on_event_callback = on_event_callback

        # Dictionnaire d'état des workers, partagé entre threads -> protégé par un Lock
        self.status_dict = {}
        self._verrou_status = threading.Lock()

        # Une file d'entrée par worker : {worker_id: Queue}
        self.worker_queues = {}
        # Distribution tournante (round-robin), protégée par un Lock
        self._rr_index = 0
        self._verrou_dispatch = threading.Lock()

        # Files partagées : résultats et télémétrie
        self.result_queue = mp.Queue()
        self.telemetry_queue = mp.Queue()

        # Signal d'arrêt pour les processus workers
        self.stop_event = mp.Event()

        # Processus workers : {worker_id: DocumentWorker}
        self.workers = {}

        # Thread de supervision
        self._monitor_thread = None
        self._arret = False

    def start(self):
        """Démarre les workers et le thread de supervision."""
        if self._arret is False and self._monitor_thread is not None:
            return   # déjà démarré

        self._arret = False
        self.stop_event.clear()
        print("Démarrage du superviseur avec", self.config.NUM_WORKERS, "workers")

        # Créer et lancer les N processus workers
        for worker_id in range(self.config.NUM_WORKERS):
            self._spawn_worker(worker_id)

        # Thread de surveillance (démon)
        self._monitor_thread = threading.Thread(
            target=self._supervision_loop,
            name="SupervisorMonitorThread",
            daemon=True,
        )
        self._monitor_thread.start()

    def _spawn_worker(self, worker_id, restarts=0):
        """Crée une file neuve, puis crée et lance un worker."""
        task_q = mp.Queue()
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

        # On garde le nombre de tâches terminées de l'ancien worker (s'il existe)
        with self._verrou_status:
            anciennes_taches = self.status_dict.get(worker_id, {}).get("tasks_completed", 0)
            self.status_dict[worker_id] = {
                "worker_id": worker_id,
                "pid": worker.pid,
                "state": WorkerState.STARTING.value,
                "tasks_completed": anciennes_taches,
                "current_doc_id": None,
                "last_heartbeat": time.time(),
                "restarts_count": restarts,
            }

        print("Worker", worker_id, "démarré (PID", worker.pid, ")")

        if self.on_event_callback:
            self.on_event_callback("WORKER_SPAWNED", {
                "worker_id": worker_id,
                "pid": worker.pid,
                "restarts": restarts,
            })
        return worker

    def _drain_telemetry(self):
        """Lit tous les messages de télémétrie envoyés par les workers."""
        # Le verrou garantit qu'un seul thread lit la file à la fois
        with self._verrou_status:
            while not self.telemetry_queue.empty():
                msg = self.telemetry_queue.get()
                wid = msg.get("worker_id")
                if wid in self.status_dict:
                    info = self.status_dict[wid]
                    if msg.get("inc_tasks"):
                        info["tasks_completed"] = info["tasks_completed"] + 1
                    info["pid"] = msg.get("pid", info["pid"])
                    info["state"] = msg.get("state", info["state"])
                    info["current_doc_id"] = msg.get("current_doc_id")
                    info["last_heartbeat"] = msg.get("timestamp", time.time())

    def _supervision_loop(self):
        """Surveille les workers et relance ceux qui sont morts."""
        while not self._arret:
            try:
                # 1. Mettre à jour l'état à partir de la télémétrie
                self._drain_telemetry()

                # 2. Vérifier chaque worker
                for worker_id in list(self.workers.keys()):
                    worker = self.workers[worker_id]

                    if not worker.is_alive():
                        code = worker.exitcode
                        print("ALERTE : worker", worker_id, "(PID", worker.pid, ") arrêté, exitcode =", code)

                        # Marquer le worker comme planté
                        with self._verrou_status:
                            info = self.status_dict[worker_id]
                            restarts = info["restarts_count"] + 1
                            info["state"] = WorkerState.CRASHED.value

                        if self.on_event_callback:
                            self.on_event_callback("WORKER_CRASHED", {
                                "worker_id": worker_id,
                                "pid": worker.pid,
                                "exitcode": code,
                                "restarts": restarts,
                            })

                        # Nettoyer l'ancien processus, puis relancer un nouveau worker
                        worker.join()
                        new_worker = self._spawn_worker(worker_id, restarts)

                        if self.on_event_callback:
                            self.on_event_callback("WORKER_RESURRECTED", {
                                "worker_id": worker_id,
                                "new_pid": new_worker.pid,
                                "restarts": restarts,
                            })

            except Exception as e:
                # Une erreur ne doit pas arrêter la supervision
                print("Erreur dans la supervision :", e)

            # Pause entre deux inspections
            time.sleep(self.config.SUPERVISOR_CHECK_INTERVAL)

    def submit_document(self, document):
        """Envoie un document au worker suivant (round-robin)."""
        with self._verrou_dispatch:
            cible = self._rr_index % self.config.NUM_WORKERS
            self._rr_index += 1
            self.worker_queues[cible].put(document)

    def get_workers_telemetry(self):
        """Retourne la liste WorkerHealth de tous les workers (pour le dashboard)."""
        self._drain_telemetry()
        resultat = []
        with self._verrou_status:
            for worker_id in range(self.config.NUM_WORKERS):
                info = self.status_dict.get(worker_id)
                if info is None:
                    continue
                resultat.append(WorkerHealth(
                    worker_id=worker_id,
                    pid=info["pid"],
                    state=WorkerState(info["state"]),
                    tasks_completed=info["tasks_completed"],
                    current_doc_id=info["current_doc_id"],
                    last_heartbeat=info["last_heartbeat"],
                    restarts_count=info["restarts_count"],
                ))
        return resultat

    def simulate_worker_crash(self, worker_id):
        """Tue brutalement un worker pour tester la résilience."""
        worker = self.workers.get(worker_id)
        if worker is not None and worker.is_alive():
            print("Démonstration : kill du worker", worker_id, "(PID", worker.pid, ")")
            worker.kill()
            return True
        return False

    def stop(self):
        """Arrêt ordonné du superviseur et des workers."""
        if self._arret or self._monitor_thread is None:
            return
        print("Arrêt du superviseur...")

        # 1. Arrêter la supervision (pour ne plus relancer de workers)
        self._arret = True
        self._monitor_thread.join()

        # 2. Prévenir les workers : signal d'arrêt + None dans chaque file
        self.stop_event.set()
        for q in self.worker_queues.values():
            q.put(None)

        # 3. Laisser une seconde aux workers, puis forcer l'arrêt de ceux qui restent
        time.sleep(1)
        for worker_id, worker in self.workers.items():
            if worker.is_alive():
                print("Arrêt forcé du worker", worker_id)
                worker.terminate()
            worker.join()

        self._monitor_thread = None
        print("Superviseur arrêté")