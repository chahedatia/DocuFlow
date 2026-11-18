"""Tests d'intégration de la plateforme concurrente DocuFlow.

Valide la chaîne complète : Ingestion (Dossier / Socket TCP) -> Distribution IPC Multiprocessing ->
Stockage Index RLock -> Journalisation disque.
"""

import json
from pathlib import Path
import socket
import struct
import time
import unittest

from docuflow.config import DocuFlowConfig
from docuflow.orchestrator import DocuFlowOrchestrator


class TestDocuFlowIntegration(unittest.TestCase):
    """Test du pipeline de bout en bout."""

    def setUp(self) -> None:
        self.config = DocuFlowConfig()
        self.config.NUM_WORKERS = 2
        self.config.SOCKET_PORT = 9199  # Port dédié aux tests
        self.config.UDP_PORT = 9198     # Port UDP dédié aux tests
        self.config.DASHBOARD_PORT = 8180
        self.config.OCR_COMPLEXITY_ITERATIONS = 5_000
        self.config.ensure_directories()
        self.orchestrator = DocuFlowOrchestrator(self.config)
        self.orchestrator.start()
        time.sleep(0.4)

    def tearDown(self) -> None:
        self.orchestrator.stop()

    def test_folder_watcher_ingestion_and_indexing(self) -> None:
        """Dépose un fichier dans le dossier surveillé et vérifie son ingestion et son indexation."""
        test_file = self.config.INCOMING_DIR / "facture_auto.txt"
        test_file.write_text("Facture de démonstration pour le module FolderWatcher.", encoding="utf-8")

        indexed_doc = None
        for _ in range(40):
            time.sleep(0.1)
            # Recherche par nom de fichier ou mot-clé
            results = self.orchestrator.index.search("facture")
            for r in results:
                if "facture_auto" in r.filename:
                    indexed_doc = r
                    break
            if indexed_doc:
                break

        self.assertIsNotNone(indexed_doc, "Le document déposé dans le dossier n'a pas été indexé !")
        self.assertIn("facture", indexed_doc.filename)
        # Vérification que le fichier source a bien été archivé dans processed
        processed_file = self.config.PROCESSED_DIR / "facture_auto.txt"
        self.assertTrue(processed_file.exists(), "Le fichier n'a pas été déplacé vers le dossier d'archivage !")
        print(f"\n[OK] Fichier détecté par FolderWatcher, archivé et indexé (ID: {indexed_doc.doc_id}) !")

    def test_tcp_socket_ingestion_and_indexing(self) -> None:
        """Envoie un document via la socket TCP et vérifie son indexation finale."""
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            sock.connect((self.config.SOCKET_HOST, self.config.SOCKET_PORT))
        except PermissionError:
            sock.close()
            self.skipTest("Environnement sandbox : sockets réseau TCP externes restreintes.")
            return

        try:
            payload = {
                "id": "integ_001",
                "filename": "facture_tcp.txt",
                "content": "Facture numéro 4029 pour prestation logicielle informatique.",
                "doc_type": "facture",
                "pages": 1,
            }
            body = json.dumps(payload).encode("utf-8")
            header = struct.pack("!I", len(body))
            sock.sendall(header + body)

            # Réception acquittement
            ack_hdr = sock.recv(4)
            ack_len = struct.unpack("!I", ack_hdr)[0]
            ack_bytes = sock.recv(ack_len)
            ack_data = json.loads(ack_bytes.decode("utf-8"))
            self.assertEqual(ack_data["status"], "ACCEPTED")

            # Attente du traitement dans le pipeline (multiprocessing -> index)
            indexed_doc = None
            for _ in range(30):
                time.sleep(0.1)
                indexed_doc = self.orchestrator.index.get_document("integ_001")
                if indexed_doc:
                    break

            self.assertIsNotNone(indexed_doc, "Le document envoyé par TCP n'a pas été indexé !")
            self.assertEqual(indexed_doc.doc_id, "integ_001")
            print(f"[OK] Document TCP {indexed_doc.doc_id} indexé avec succès par Worker #{indexed_doc.worker_id} !")
        finally:
            sock.close()


if __name__ == "__main__":
    unittest.main()
