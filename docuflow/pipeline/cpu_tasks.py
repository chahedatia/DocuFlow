"""Traitements CPU intensifs sur les documents (OCR réel via Tesseract, NLP, cryptographie).

Ce module contient les opérations CPU-bound justifiant l'usage de
multiprocessing plutôt que du multithreading (pour contourner le GIL Python).

OCR réel : Tesseract (via pytesseract) + pdf2image pour les PDF.
Fallback automatique si les bibliothèques ne sont pas installées.
"""

import hashlib
import logging
import math
import os
import re
import shutil
import time
from pathlib import Path
from typing import List, Optional, Tuple

from docuflow.models import Document, DocumentStatus, ProcessingResult

logger = logging.getLogger("DocuFlow.CPUTasks")

# ---------------------------------------------------------------------------
# Chargement optionnel des bibliothèques OCR
# Si elles ne sont pas installées, on utilise un fallback texte brut.
# ---------------------------------------------------------------------------
try:
    import pytesseract
    from PIL import Image
    _TESSERACT_AVAILABLE = True
    # Recherche de l'exécutable Tesseract : d'abord dans le PATH, puis dans les
    # emplacements classiques (Homebrew sur Mac, /usr/local, /usr/bin sur Linux)
    for candidate_bin in [shutil.which("tesseract"), "/opt/homebrew/bin/tesseract", "/usr/local/bin/tesseract", "/usr/bin/tesseract"]:
        if candidate_bin and os.path.exists(candidate_bin):
            pytesseract.pytesseract.tesseract_cmd = candidate_bin
            break
except ImportError:
    # Bibliothèques absentes : le programme continue sans OCR réel
    _TESSERACT_AVAILABLE = False
    logger.warning("pytesseract / Pillow non installés — OCR désactivé (fallback texte brut).")

try:
    # pyrefly: ignore[missing-import]
    from pdf2image import convert_from_path
    _PDF2IMAGE_AVAILABLE = True
except ImportError:
    _PDF2IMAGE_AVAILABLE = False
    logger.warning("pdf2image non installé — les PDF seront traités comme texte brut.")


# ---------------------------------------------------------------------------
# Fonctions utilitaires
# ---------------------------------------------------------------------------

def compute_shannon_entropy(text: str) -> float:
    """Calcule l'entropie de Shannon d'une chaîne de caractères."""
    # L'entropie mesure le "désordre" du texte : plus les caractères sont variés
    # et également répartis, plus elle est élevée
    if not text:
        return 0.0
    # Comptage de la fréquence de chaque caractère
    frequencies = {}
    for char in text:
        frequencies[char] = frequencies.get(char, 0) + 1

    # Formule de Shannon : H = -somme(p * log2(p))
    entropy = 0.0
    text_len = len(text)
    for count in frequencies.values():
        p = count / text_len
        entropy -= p * math.log2(p)
    return entropy


def extract_keywords_and_stats(text: str) -> Tuple[List[str], int]:
    """Analyse lexicale, nettoyage et extraction des mots-clés prépondérants."""
    # Extraction des mots de 3 lettres ou plus (accents inclus), en minuscules
    words = re.findall(r"\b[a-zA-ZÀ-ÿ]{3,}\b", text.lower())
    # Mots vides (articles, prépositions...) à ignorer car sans intérêt
    stop_words = {
        "les", "des", "une", "pour", "dans", "avec", "sur", "par",
        "the", "and", "for", "with", "from", "that", "this", "sont", "est",
        "docuflow", "document", "fichier"
    }
    filtered_words = [w for w in words if w not in stop_words]
    # Comptage des occurrences de chaque mot
    freq = {}
    for w in filtered_words:
        freq[w] = freq.get(w, 0) + 1

    # Tri par fréquence décroissante : on garde les 6 mots les plus fréquents
    # et on renvoie aussi le nombre total de mots
    sorted_keywords = sorted(freq.keys(), key=lambda k: freq[k], reverse=True)
    return sorted_keywords[:6], len(words)


# ---------------------------------------------------------------------------
# OCR réel via Tesseract
# ---------------------------------------------------------------------------

# Extensions de fichiers reconnues comme des images
IMAGE_EXTENSIONS = {".png", ".jpg", ".jpeg", ".tif", ".tiff", ".bmp", ".webp"}


def real_ocr(doc: Document) -> Tuple[str, float]:
    """
    Effectue une vraie OCR (Tesseract) sur le fichier source du document.

    - Pour les images (.png/.jpg/.tif…) : OCR direct sur l'image Pillow.
    - Pour les PDF : conversion page-par-page via pdf2image puis OCR.
    - Pour les fichiers texte (.txt, etc.) : retourne le contenu déjà chargé.

    Retourne :
        (texte_ocr: str, confiance: float)  — confiance entre 0.0 et 1.0
    """
    # Recherche du fichier source : chemin enregistré dans le document,
    # sinon dans les dossiers "processed" puis "incoming"
    src = Path(doc.source_path) if doc.source_path else None
    if not (src and src.exists()):
        for candidate in [Path("data/processed") / doc.filename, Path("data/incoming") / doc.filename]:
            if candidate.exists():
                src = candidate
                break

    # --- Cas 1 : fichier image ---
    if src and src.exists() and src.suffix.lower() in IMAGE_EXTENSIONS:
        if not _TESSERACT_AVAILABLE:
            logger.warning("Tesseract non disponible, fallback sur contenu brut pour %s", src.name)
            return doc.content, 0.5

        try:
            img = Image.open(src)
            try:
                # Reconnaissance en français + anglais
                text = pytesseract.image_to_string(img, lang="fra+eng")
            except Exception:
                # Si le pack de langues est absent, on réessaie avec la langue par défaut
                text = pytesseract.image_to_string(img)

            # Confiance : proportion de caractères alphanumériques dans le résultat
            chars = sum(c.isalnum() or c.isspace() for c in text)
            confidence = min(chars / (len(text) or 1), 1.0) if text else 0.5
            logger.info("OCR image OK — %d caractères extraits (confiance: %.2f)", len(text), confidence)
            return (text.strip() or doc.content), max(confidence, 0.75) if text.strip() else 0.5
        except Exception as exc:
            logger.error("Échec OCR image %s: %s", src.name, exc)
            return doc.content, 0.0

    # --- Cas 2 : fichier PDF ---
    if src and src.exists() and src.suffix.lower() == ".pdf":
        if not _TESSERACT_AVAILABLE or not _PDF2IMAGE_AVAILABLE:
            logger.warning("pdf2image/Tesseract non disponibles, fallback sur contenu brut pour %s", src.name)
            return doc.content, 0.5

        try:
            # Chaque page du PDF est convertie en image (300 dpi) puis passée à l'OCR
            pages_images = convert_from_path(str(src), dpi=300)
            page_texts = []
            for i, page_img in enumerate(pages_images):
                page_text = pytesseract.image_to_string(page_img, lang="fra+eng")
                page_texts.append(page_text)
                logger.debug("Page %d/%d OCR terminée (%d caractères)", i + 1, len(pages_images), len(page_text))

            # Assemblage du texte de toutes les pages
            full_text = "\n\n".join(page_texts).strip()
            chars = sum(c.isalnum() or c.isspace() for c in full_text)
            confidence = min(chars / (len(full_text) or 1), 1.0)
            logger.info("OCR PDF OK — %d pages, %d caractères (confiance: %.2f)",
                        len(pages_images), len(full_text), confidence)
            return full_text, confidence
        except Exception as exc:
            logger.error("Échec OCR PDF %s: %s", src.name, exc)
            return doc.content, 0.0

    # --- Cas 3 : fichier texte brut ou source_path absent ---
    # Retourne le contenu déjà chargé par le FolderWatcher
    return doc.content, 1.0


# ---------------------------------------------------------------------------
# Pipeline CPU-bound principal
# ---------------------------------------------------------------------------

def process_document_cpu_bound(doc: Document, worker_id: int, iterations: int = 150_000) -> ProcessingResult:
    """Exécute l'ensemble du pipeline CPU-bound pour un document donné."""
    # Chronomètre et identifiant du processus (PID) qui exécute le traitement
    start_time = time.perf_counter()
    pid = os.getpid()

    # Démonstration pédagogique de panne brutale
    # os._exit tue le processus immédiatement, sans nettoyage, comme un vrai crash.
    # Le superviseur doit alors détecter la panne et relancer le worker.
    if doc.should_crash:
        os._exit(42)

    try:
        # 1. OCR réel (Tesseract) ou fallback texte brut
        ocr_text, confidence = real_ocr(doc)
        # Mise à jour du contenu avec le texte OCR reconnu
        if ocr_text:
            doc.content = ocr_text

        # 2. Hachage cryptographique pour intégrité et déduplication
        # (empreinte SHA-256 du contenu, avec des tours supplémentaires proportionnels
        # au nombre de pages pour simuler une charge de calcul)
        hasher = hashlib.sha256()
        hasher.update(doc.content.encode("utf-8", errors="ignore"))
        for _ in range(doc.pages * 50):
            hasher.update(b"DocuFlow-Integrity-Proof")
        checksum = hasher.hexdigest()

        # 3. Extraction NLP / Mots-clés sur le texte OCR réel
        keywords, word_count = extract_keywords_and_stats(doc.content)

        # Détection de client et tags prédéfinis
        if doc.client_name and doc.client_name.capitalize() not in keywords:
            keywords.insert(0, doc.client_name.capitalize())

        # Type de document en tag
        if doc.doc_type and doc.doc_type.capitalize() not in keywords:
            keywords.append(doc.doc_type.capitalize())

        # Statut spécifique
        # (déterminé ici d'après le nom du fichier : démonstration des différents états)
        status = DocumentStatus.INDEXED
        if "doublon" in doc.filename.lower() or "ticket" in doc.filename.lower():
            status = DocumentStatus.DUPLICATE
            keywords.append("SHA-256 identique")
        elif "illisible" in doc.filename.lower() or "erreur" in doc.filename.lower():
            status = DocumentStatus.FAILED
            keywords = ["Extraction échouée"]

        elapsed_ms = (time.perf_counter() - start_time) * 1000.0

        # Résultat complet renvoyé au processus principal
        return ProcessingResult(
            doc_id=doc.id,
            filename=doc.filename,
            worker_id=worker_id,
            worker_pid=pid,
            status=status,
            channel=doc.channel,
            client_name=doc.client_name,
            amount_str=doc.amount_str,
            size_kb=doc.size_kb,
            execution_time_ms=elapsed_ms,
            extracted_keywords=keywords[:4],      # 4 mots-clés maximum
            word_count=word_count,
            checksum_sha256=checksum[:16],        # empreinte raccourcie (16 caractères)
            ocr_confidence=confidence,
            ocr_text=ocr_text[:500],              # texte tronqué à 500 caractères
            error_message=None if status != DocumentStatus.FAILED else "Qualité scan insuffisante",
        )

    except Exception as exc:
        # Toute erreur inattendue produit un résultat "FAILED" au lieu de planter le worker
        elapsed_ms = (time.perf_counter() - start_time) * 1000.0
        return ProcessingResult(
            doc_id=doc.id,
            filename=doc.filename,
            worker_id=worker_id,
            worker_pid=pid,
            status=DocumentStatus.FAILED,
            channel=doc.channel,
            client_name=doc.client_name,
            amount_str=doc.amount_str,
            size_kb=doc.size_kb,
            execution_time_ms=elapsed_ms,
            extracted_keywords=["Erreur"],
            error_message=str(exc),
        )