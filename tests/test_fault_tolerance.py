"""Test de tolérance aux pannes et de résilience du superviseur de processus.

Vérifie que la mort brutale d'un worker (SIGKILL ou crash applicatif) est
détectée par le superviseur, qu'un worker de remplacement est démarré
automatiquement et que le pipeline continue d'opérer sans interruption.
"""

import time
import unittest

from docuflow.config import DocuFlowConfig
from docuflow.models import Document, DocumentStatus, ProcessingResult
from docuflow.pipeline.supervisor import ProcessSupervisor


class TestFaultTolerance(unittest.TestCase):
    """Validation de la reprise sur panne et du pattern Superviseur."""

    def setUp(self) -> None:
        self.config = DocuFlowConfig()
        self.config.NUM_WORKERS = 2
        self.config.OCR_COMPLEXITY_ITERATIONS = 5_000  # Itérations réduites pour rapidité du test
        self.config.SUPERVISOR_CHECK_INTERVAL = 0.2
        self.supervisor = ProcessSupervisor(self.config)
        self.supervisor.start()

    def tearDown(self) -> None:
        self.supervisor.stop()

    def test_worker_crash_and_automatic_resurrection(self) -> None:
        """Un worker tué par SIGKILL doit être immédiatement réanimé avec un nouveau PID."""
        time.sleep(0.5)  # Attente démarrage workers

        telemetry_initial = self.supervisor.get_workers_telemetry()
        self.assertEqual(len(telemetry_initial), 2)
        initial_pid_w0 = telemetry_initial[0].pid
        self.assertGreater(initial_pid_w0, 0)

        # 1. Traitement préalable pour vérifier que tout est fonctionnel
        doc1 = Document(id="doc_pre_crash", filename="test1.txt", content="Contenu sain")
        self.supervisor.submit_document(doc1)
        res1: ProcessingResult = self.supervisor.result_queue.get(timeout=3.0)
        self.assertEqual(res1.status, DocumentStatus.INDEXED)

        # 2. Simulation de panne brutale sur le worker #0
        print(f"\n[CRASH TEST] Envoi de SIGKILL au worker #0 (PID: {initial_pid_w0})...")
        killed = self.supervisor.simulate_worker_crash(0)
        self.assertTrue(killed, "L'envoi de signal de crash a échoué")

        # 3. Attente de la détection et résurrection par le superviseur
        resurrected = False
        new_pid_w0 = 0
        for _ in range(25):  # 25 x 0.1s = 2.5 secondes max
            time.sleep(0.1)
            telemetry_now = self.supervisor.get_workers_telemetry()
            w0 = telemetry_now[0]
            if w0.pid != initial_pid_w0 and w0.pid > 0 and w0.restarts_count >= 1:
                resurrected = True
                new_pid_w0 = w0.pid
                break

        self.assertTrue(
            resurrected,
            f"Le superviseur n'a pas réanimé le worker #0 dans le délai imparti ! (Ancien PID: {initial_pid_w0})"
        )
        print(f"[RÉSILIENCE OK] Worker #0 réanimé avec succès ! Nouveau PID: {new_pid_w0} (Restarts: 1)")

        # 4. Vérification que le pipeline fonctionne toujours avec le nouveau worker
        doc2 = Document(id="doc_post_crash", filename="test2.txt", content="Contenu après résurrection")
        self.supervisor.submit_document(doc2)
        res2: ProcessingResult = self.supervisor.result_queue.get(timeout=3.0)
        self.assertEqual(res2.status, DocumentStatus.INDEXED)
        print(f"[TRAITEMENT OK] Document #{res2.doc_id} traité après la panne par Worker #{res2.worker_id} !")


if __name__ == "__main__":
    unittest.main()
