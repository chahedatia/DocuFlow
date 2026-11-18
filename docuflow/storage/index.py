"""Index inversé et registre documentaire en mémoire partagée.

Ce module illustre la synchronisation multi-thread via verrous (threading.RLock)
et intègre un commutateur pédagogique pour provoquer délibérément
une situation de compétition (Race Condition / Lost Updates) lors des démos.
"""

from collections import defaultdict
import logging
import threading
import time
from typing import Any, Dict, List, Optional, Set

from docuflow.models import ProcessingResult

logger = logging.getLogger("DocuFlow.Index")


class ThreadSafeDocumentIndex:
    """Index documentaire en mémoire avec synchronisation commutable."""

    def __init__(self, use_lock: bool = True) -> None:
        self._lock = threading.RLock()
        self.use_lock: bool = use_lock

        self._documents: Dict[str, ProcessingResult] = {}
        self._documents_order: List[str] = []
        self._inverted_index: Dict[str, Set[str]] = defaultdict(set)
        self._word_frequencies: Dict[str, int] = defaultdict(int)

        self._atomic_total_processed: int = 0
        self._vulnerable_counter: int = 0
        self._race_condition_gap: int = 0

    def set_lock_enabled(self, enabled: bool) -> None:
        """Active ou désactive dynamiquement le verrou (pour la démonstration)."""
        with self._lock:
            self.use_lock = enabled
            logger.info("État du verrou d'index modifié: use_lock = %s", enabled)

    def add_result(self, result: ProcessingResult) -> None:
        """Enregistre un résultat de traitement dans l'index."""
        with self._lock:
            self._atomic_total_processed += 1

        if self.use_lock:
            with self._lock:
                self._unsafe_add_result(result)
        else:
            self._unsafe_add_result(result)

    def _unsafe_add_result(self, result: ProcessingResult) -> None:
        """Mise à jour interne vulnérable aux accès concurrents simultanés."""
        if result.doc_id not in self._documents:
            self._documents_order.append(result.doc_id)
        self._documents[result.doc_id] = result

        current = self._vulnerable_counter
        time.sleep(0.00005)
        self._vulnerable_counter = current + 1

        for keyword in result.extracted_keywords:
            self._inverted_index[keyword.lower()].add(result.doc_id)
            current_freq = self._word_frequencies[keyword.lower()]
            self._word_frequencies[keyword.lower()] = current_freq + 1

        if result.client_name:
            self._inverted_index[result.client_name.lower()].add(result.doc_id)

        self._race_condition_gap = max(0, self._atomic_total_processed - self._vulnerable_counter)

    def get_all_documents(self) -> List[ProcessingResult]:
        """Retourne tous les documents triés du plus récent au plus ancien."""
        with self._lock:
            return [self._documents[did] for did in reversed(self._documents_order) if did in self._documents]

    def search(self, keyword: str) -> List[ProcessingResult]:
        """Recherche plein-texte thread-safe par mot-clé ou nom de client."""
        clean_keyword = keyword.lower().strip()
        with self._lock:
            if not clean_keyword:
                return self.get_all_documents()

            matching_ids = set()
            for kw, doc_ids in self._inverted_index.items():
                if clean_keyword in kw:
                    matching_ids.update(doc_ids)

            # Recherche également dans le nom du fichier
            for did, doc in self._documents.items():
                if clean_keyword in doc.filename.lower() or (doc.client_name and clean_keyword in doc.client_name.lower()):
                    matching_ids.add(did)

            return [self._documents[did] for did in reversed(self._documents_order) if did in matching_ids]

    def get_document(self, doc_id: str) -> Optional[ProcessingResult]:
        """Récupère un document par son identifiant unique."""
        with self._lock:
            return self._documents.get(doc_id)

    def get_stats(self) -> Dict[str, Any]:
        """Retourne un instantané statistique de l'index."""
        with self._lock:
            total_words = sum(self._word_frequencies.values())
            avg_conf = (
                sum(doc.ocr_confidence for doc in self._documents.values()) / len(self._documents)
                if self._documents else 0.0
            )

            top_words = sorted(
                self._word_frequencies.items(),
                key=lambda item: item[1],
                reverse=True
            )[:10]

            return {
                "total_documents_registered": len(self._documents),
                "atomic_reference_counter": self._atomic_total_processed,
                "vulnerable_counter": self._vulnerable_counter,
                "race_condition_gap": self._race_condition_gap,
                "lock_enabled": self.use_lock,
                "distinct_keywords": len(self._inverted_index),
                "total_words_indexed": total_words,
                "average_ocr_confidence": round(avg_conf, 3),
                "top_keywords": dict(top_words),
            }

    def clear(self) -> None:
        """Réinitialise complètement l'index."""
        with self._lock:
            self._documents.clear()
            self._documents_order.clear()
            self._inverted_index.clear()
            self._word_frequencies.clear()
            self._atomic_total_processed = 0
            self._vulnerable_counter = 0
            self._race_condition_gap = 0
