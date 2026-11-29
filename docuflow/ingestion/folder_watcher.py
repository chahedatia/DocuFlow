import threading
import time
import shutil

from docuflow.models import Document, DocumentStatus


class FolderWatcher(threading.Thread):
    """Thread qui surveille un dossier et envoie les nouveaux fichiers au pipeline."""

    def __init__(self, config, on_document_received):
        threading.Thread.__init__(self)
        self.config = config
        self.on_document_received = on_document_received
        self._arret = False          # variable d'arrêt
        self.daemon = True           
    def run(self):
        print("Surveillance démarrée")
        while not self._arret:
            # Parcourir les fichiers du dossier d'arrivée
            for chemin in self.config.INCOMING_DIR.glob("*"):
                # Ignorer les fichiers cachés ou temporaires
                if chemin.name.startswith(".") or chemin.suffix == ".tmp":
                    continue
                if chemin.is_file():
                    self.traiter(chemin)

            # Pause entre deux scans
            time.sleep(self.config.WATCHER_POLL_INTERVAL)
        print("Surveillance arrêtée")

    def traiter(self, chemin):
        try:
            # Vérifier que le fichier n'est pas en cours d'écriture
            taille_initiale = chemin.stat().st_size
            time.sleep(0.05)
            if not chemin.exists() or chemin.stat().st_size != taille_initiale:
                return  # Fichier encore en cours d'écriture, traité au prochain tour

            # Lire le contenu du fichier
            contenu = chemin.read_text(encoding="utf-8", errors="replace")
            pages = max(1, len(contenu) // 1500 + 1)
            crash = "crash" in chemin.name.lower() or "poison" in chemin.name.lower()

            # Créer le document
            destination = self.config.PROCESSED_DIR / chemin.name
            doc = Document(
                filename=chemin.name,
                source_path=str(destination.resolve()),
                content=contenu,
                doc_type="scan_dossier",
                channel="Dossier",
                pages=pages,
                should_crash=crash,
                status=DocumentStatus.INGESTED,
            )

            # Envoyer au pipeline puis archiver le fichier
            self.on_document_received(doc, source="Dossier")
            shutil.move(str(chemin), str(destination))
            print("Fichier ingéré :", chemin.name)

        except Exception as e:
            # En cas d'erreur : déplacer vers le dossier des échecs
            print("Échec pour", chemin.name, ":", e)
            shutil.move(str(chemin), str(self.config.FAILED_DIR / chemin.name))

    def stop(self):
        self._arret = True