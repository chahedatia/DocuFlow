# Importation du module multiprocessing pour exécuter des tâches dans des processus séparés (sans le GIL)
import multiprocessing as mp
# Importation du module os pour accéder aux informations système (ex. : PID du processus)
import os
# Importation du module time pour gérer les horodatages (timestamps)
import time
# Importation de Optional depuis typing pour indiquer qu'un paramètre peut être None
from typing import Optional
# Importation des modèles métiers Document et WorkerState depuis docuflow.models
from docuflow.models import Document, WorkerState
# Importation de la fonction de traitement intensif CPU depuis docuflow.pipeline.cpu_tasks
from docuflow.pipeline.cpu_tasks import process_document_cpu_bound


# Définition de la classe DocumentWorker qui hérite de mp.Process (chaque instance est un processus OS)
class DocumentWorker(mp.Process):
    # Docstring décrivant le rôle de la classe dans son propre espace mémoire
    """Worker autonome opérant dans son propre espace d'adressage mémoire."""

    # Constructeur de la classe appelé lors de la création d'une instance DocumentWorker(...)
    def __init__(
        # Premier paramètre : l'instance elle-même (passée automatiquement par Python)
        self,
        # Identifiant numérique unique du worker
        worker_id: int,
        # File IPC d'entrée contenant les documents à traiter
        task_queue: mp.Queue,
        # File IPC de sortie pour envoyer les résultats de traitement
        result_queue: mp.Queue,
        # File IPC dédiée à l'envoi de l'état et des métriques (télémétrie)
        telemetry_queue: mp.Queue,
        # Événement partagé utilisé pour signaler l'arrêt des workers
        stop_event: mp.Event,
        # Nombre d'itérations OCR par défaut pour le calcul CPU
        ocr_iterations: int = 150_000,
    # Annotation indiquant que __init__ ne retourne rien (None)
    ) -> None:
        # Appel du constructeur parent (mp.Process) avec un nom de processus et le mode démon activé
        super().__init__(name=f"DocuWorker-{worker_id}", daemon=True)
        # Stockage de l'identifiant du worker sur l'instance
        self.worker_id = worker_id
        # Stockage de la file des tâches sur l'instance
        self.task_queue = task_queue
        # Stockage de la file des résultats sur l'instance
        self.result_queue = result_queue
        # Stockage de la file de télémétrie sur l'instance
        self.telemetry_queue = telemetry_queue
        # Stockage de l'événement d'arrêt sur l'instance
        self.stop_event = stop_event
        # Stockage du nombre d'itérations OCR sur l'instance
        self.ocr_iterations = ocr_iterations

    # Méthode interne ("privée" par convention avec _) pour envoyer un message de télémétrie
    def _send_telemetry(
        # Référence à l'instance courante
        self,
        # Nouvel état du worker (IDLE, BUSY, STOPPED)
        state: WorkerState,
        # Identifiant optionnel du document en cours de traitement
        current_doc_id: Optional[str] = None,
        # Booléen indiquant s'il faut incrémenter le compteur de tâches terminées
        inc_tasks: bool = False,
    # Annotation indiquant que la méthode ne retourne rien
    ) -> None:
        # Docstring expliquant le rôle de _send_telemetry
        """Transmet l'état du worker vers le superviseur via la file IPC."""
        # Début d'un bloc protégé pour éviter qu'un souci d'envoi ne fasse planter le worker
        try:
            # Insertion non bloquante d'un dictionnaire d'état dans telemetry_queue
            self.telemetry_queue.put_nowait({
                # Identifiant logique du worker
                "worker_id": self.worker_id,
                # Identifiant réel du processus OS (PID) exécutant ce code
                "pid": os.getpid(),
                # Valeur textuelle/primitive de l'état (ex. : "IDLE" ou "BUSY")
                "state": state.value,
                # ID du document traité actuellement (ou None si inactif)
                "current_doc_id": current_doc_id,
                # Indique au superviseur si une tâche vient d'être complétée
                "inc_tasks": inc_tasks,
                # Horodatage UNIX actuel en secondes
                "timestamp": time.time(),
            })
        # Capture toute exception (ex. : queue pleine) sans interrompre le programme
        except Exception:
            # Ignore l'erreur silencieusement
            pass

    # Méthode principale exécutée automatiquement lorsque le processus démarre via .start()
    def run(self) -> None:
        # Docstring décrivant la boucle principale du worker
        """Boucle principale d'exécution du worker."""
        # Récupération du PID du processus courant (non réutilisé ensuite dans cette méthode)
        pid = os.getpid()
        # Notification initiale au superviseur : le worker est prêt et inactif (IDLE)
        self._send_telemetry(WorkerState.IDLE)

        # Boucle continue tant que stop_event n'a pas été activé (is_set() == False)
        while not self.stop_event.is_set():
            # Bloc try global du tour de boucle pour gérer interruptions et erreurs inattendues
            try:
                # Bloc try interne dédié à la récupération d'une tâche avec délai d'attente (timeout)
                try:
                    # Attend un document dans task_queue pendant au maximum 0.2 seconde
                    task: Document = self.task_queue.get(timeout=0.2)
                # Si aucune tâche n'arrive avant 0.2s (Empty) ou en cas d'erreur de lecture
                except Exception:
                    # Envoie un signal "heartbeat" indiquant que le worker est toujours vivant et IDLE
                    self._send_telemetry(WorkerState.IDLE)
                    # Passe directement à l'itération suivante de la boucle while
                    continue

                # Vérifie si l'élément reçu est la sentinelle None (signal d'arrêt explicite)
                if task is None:
                    # Quitte immédiatement la boucle while
                    break

                # Informe le superviseur que le worker passe en BUSY sur task.id
                self._send_telemetry(WorkerState.BUSY, current_doc_id=task.id)

                # Exécute le traitement lourd (OCR / CPU) sur le document
                result = process_document_cpu_bound(
                    # Document à traiter
                    doc=task,
                    # Identifiant du worker ayant effectué le traitement
                    worker_id=self.worker_id,
                    # Nombre d'itérations CPU configuré
                    iterations=self.ocr_iterations,
                )

                # Envoie le résultat du traitement dans result_queue vers le processus principal
                self.result_queue.put(result)

                # Signale le retour à IDLE et incrémente le compteur de tâches traitées
                self._send_telemetry(WorkerState.IDLE, inc_tasks=True)

            # Si le processus reçoit une interruption clavier (Ctrl+C)
            except KeyboardInterrupt:
                # Sort proprement de la boucle while
                break
            # Capture toute autre erreur survenue pendant le traitement d'une tâche
            except Exception:
                # Remet le worker à l'état IDLE pour ne pas rester bloqué en BUSY
                self._send_telemetry(WorkerState.IDLE)

        # Une fois la boucle terminée, signale que le worker est arrêté (STOPPED)
        self._send_telemetry(WorkerState.STOPPED)