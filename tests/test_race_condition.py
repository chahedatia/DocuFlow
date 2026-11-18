"""Test unitaire et intégration démontrant formellement la Race Condition.

Compare l'intégrité de l'index en mémoire partagée :
1. Avec verrou (threading.RLock) : Zéro perte de mise à jour (100% exact).
2. Sans verrou (verrou désactivé) : Pertes systématiques de mise à jour (Lost Updates).
"""

import threading
import time
import unittest

from docuflow.models import DocumentStatus, ProcessingResult
from docuflow.storage.index import ThreadSafeDocumentIndex


class TestRaceCondition(unittest.TestCase):
    """Validation de la synchronisation thread-safe vs non synchronisée."""

    def setUp(self) -> None:
        self.num_threads = 16
        self.updates_per_thread = 50
        self.expected_total = self.num_threads * self.updates_per_thread

    def _simulate_concurrent_writes(self, index: ThreadSafeDocumentIndex) -> None:
        """Lance N threads écrivant simultanément dans l'index."""
        barrier = threading.Barrier(self.num_threads)

        def worker_task(thread_id: int):
            # Barrière de synchronisation pour s'assurer que tous les threads démarrent au même instant
            barrier.wait()
            for i in range(self.updates_per_thread):
                result = ProcessingResult(
                    doc_id=f"doc_t{thread_id}_{i}",
                    filename=f"file_{thread_id}_{i}.txt",
                    worker_id=thread_id,
                    worker_pid=1000 + thread_id,
                    status=DocumentStatus.INDEXED,
                    execution_time_ms=1.5,
                    extracted_keywords=["test", f"thread_{thread_id}"],
                    word_count=100,
                    checksum_sha256="abc123hash",
                    ocr_confidence=0.95,
                )
                index.add_result(result)

        threads = [
            threading.Thread(target=worker_task, args=(tid,))
            for tid in range(self.num_threads)
        ]

        for t in threads:
            t.start()
        for t in threads:
            t.join()

    def test_synchronized_with_lock_has_zero_loss(self) -> None:
        """Avec verrou (use_lock=True), toutes les mises à jour sont conservées (0 perte)."""
        index = ThreadSafeDocumentIndex(use_lock=True)
        self._simulate_concurrent_writes(index)
        stats = index.get_stats()

        self.assertEqual(stats["atomic_reference_counter"], self.expected_total)
        self.assertEqual(stats["vulnerable_counter"], self.expected_total)
        self.assertEqual(stats["race_condition_gap"], 0, "Aucun écart ne doit exister avec verrou !")
        print(f"\n[OK] Test AVEC VERROU : {stats['vulnerable_counter']}/{self.expected_total} enregistrés (Écart = 0)")

    def test_unsynchronized_without_lock_demonstrates_lost_updates(self) -> None:
        """Sans verrou (use_lock=False), la concurrence provoque des pertes (Lost Updates)."""
        index = ThreadSafeDocumentIndex(use_lock=False)
        self._simulate_concurrent_writes(index)
        stats = index.get_stats()

        atomic_val = stats["atomic_reference_counter"]
        vulnerable_val = stats["vulnerable_counter"]
        gap = stats["race_condition_gap"]

        self.assertEqual(atomic_val, self.expected_total)
        # La valeur vulnérable doit être strictement inférieure au total attendu
        self.assertLess(
            vulnerable_val,
            self.expected_total,
            f"La race condition n'a pas provoqué de perte ! (Compteur: {vulnerable_val}/{self.expected_total})",
        )
        self.assertGreater(gap, 0, "L'écart mesuré doit être strictement supérieur à 0 !")
        print(
            f"[OK] Test SANS VERROU (Race Condition) : "
            f"{vulnerable_val}/{self.expected_total} enregistrés (Pertes mesurées = {gap} mises à jour !)"
        )


if __name__ == "__main__":
    unittest.main()
