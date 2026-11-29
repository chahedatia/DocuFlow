import threading
import time
import unicodedata


class ThreadSafeDocumentIndex:
    """Index des documents en mémoire partagée, avec un verrou qu'on peut activer ou non."""

    def __init__(self, use_lock=True):
        # Verrou réentrant : une méthode qui a le verrou peut en appeler une autre qui le prend aussi
        self._lock = threading.RLock()
        self.use_lock = use_lock

        self._documents = {}           # doc_id -> résultat
        self._documents_order = []     # doc_id dans l'ordre d'arrivée
        self._inverted_index = {}      # mot-clé -> ensemble de doc_id
        self._word_frequencies = {}    # mot-clé -> nombre d'occurrences
        self._seen_checksums = {}      # checksum_sha256 -> doc_id original (déduplication réelle)

        self._atomic_total_processed = 0   # compteur toujours protégé (référence)
        self._vulnerable_counter = 0       # compteur qui peut perdre des mises à jour
        self._race_condition_gap = 0       # écart entre les deux compteurs

    def set_lock_enabled(self, enabled):
        """Active ou désactive le verrou (pour la démonstration)."""
        with self._lock:
            self.use_lock = enabled
            self._vulnerable_counter = 0
            self._atomic_total_processed = 0
            self._race_condition_gap = 0
            print("Verrou de l'index : use_lock =", enabled)

    def is_duplicate(self, checksum: str) -> str | None:
        """Retourne le doc_id original si le checksum est déjà connu, sinon None."""
        with self._lock:
            return self._seen_checksums.get(checksum)

    def register_checksum(self, checksum: str, doc_id: str):
        """Enregistre un checksum après indexation réussie."""
        with self._lock:
            self._seen_checksums[checksum] = doc_id

    def add_result(self, result):
        """Ajoute un résultat de traitement dans l'index."""
        with self._lock:
            self._atomic_total_processed += 1

        if self.use_lock:
            with self._lock:
                self._ajouter(result)
        else:
            self._ajouter(result)    # sans verrou : situation de compétition possible

    def _ajouter(self, result):
        """Mise à jour de l'index (non protégée par elle-même)."""
        if result.doc_id not in self._documents:
            self._documents_order.append(result.doc_id)
        self._documents[result.doc_id] = result

        # Mise à jour non atomique (lecture, pause, écriture) : c'est la race condition
 
        courant = self._vulnerable_counter
        time.sleep(0.00005)
        self._vulnerable_counter = courant + 1

        for mot in result.extracted_keywords:
            mot = mot.lower()
            if mot not in self._inverted_index:
                self._inverted_index[mot] = set()
            self._inverted_index[mot].add(result.doc_id)

            if mot not in self._word_frequencies:
                self._word_frequencies[mot] = 0
            freq = self._word_frequencies[mot]
            self._word_frequencies[mot] = freq + 1

        if result.client_name:
            client = result.client_name.lower()
            if client not in self._inverted_index:
                self._inverted_index[client] = set()
            self._inverted_index[client].add(result.doc_id)

        ecart = self._atomic_total_processed - self._vulnerable_counter
        self._race_condition_gap = max(0, ecart)

    def get_all_documents(self):
        """Retourne tous les documents, du plus récent au plus ancien."""
        with self._lock:
            liste = []
            for doc_id in reversed(self._documents_order):
                liste.append(self._documents[doc_id])
            return liste

    def search(self, keyword):
        """Recherche par mot-clé, nom de client ou nom de fichier."""
        mot = keyword.strip()
        with self._lock:
            if not mot:
                return self.get_all_documents()   # le verrou réentrant (RLock) permet cet appel

            def _clean(s):
                if not s:
                    return ""
                norm = unicodedata.normalize("NFD", str(s))
                return "".join(c for c in norm if unicodedata.category(c) != "Mn").lower()

            tokens = [_clean(t) for t in mot.replace("-", " ").replace("_", " ").split() if t]
            if not tokens:
                return self.get_all_documents()

            liste = []
            for doc_id in reversed(self._documents_order):
                doc = self._documents.get(doc_id)
                if not doc:
                    continue
                searchable = _clean(
                    f"{doc.filename} {doc.client_name or ''} {doc.doc_type or ''} {doc.channel or ''}"
                )
                if all(tok in searchable for tok in tokens):
                    liste.append(doc)
            return liste

    def get_document(self, doc_id):
        """Retourne un document à partir de son identifiant (ou None)."""
        with self._lock:
            return self._documents.get(doc_id)

    def get_stats(self):
        """Retourne les statistiques de l'index."""
        with self._lock:
            total_words = 0
            for freq in self._word_frequencies.values():
                total_words += freq

            somme_conf = 0.0
            for doc in self._documents.values():
                somme_conf += doc.ocr_confidence
            moyenne = 0.0
            if len(self._documents) > 0:
                moyenne = somme_conf / len(self._documents)

            # Les 10 mots les plus fréquents : on trie des couples (fréquence, mot)
            couples = []
            for mot, freq in self._word_frequencies.items():
                couples.append((freq, mot))
            couples.sort(reverse=True)
            top_words = {}
            for freq, mot in couples[:10]:
                top_words[mot] = freq

            return {
                "total_documents_registered": len(self._documents),
                "atomic_reference_counter": self._atomic_total_processed,
                "vulnerable_counter": self._vulnerable_counter,
                "race_condition_gap": self._race_condition_gap,
                "lock_enabled": self.use_lock,
                "distinct_keywords": len(self._inverted_index),
                "total_words_indexed": total_words,
                "average_ocr_confidence": round(moyenne, 3),
                "top_keywords": top_words,
            }

    def clear(self):
        """Vide complètement l'index."""
        with self._lock:
            self._documents.clear()
            self._documents_order.clear()
            self._inverted_index.clear()
            self._word_frequencies.clear()
            self._seen_checksums.clear()
            self._atomic_total_processed = 0
            self._vulnerable_counter = 0
            self._race_condition_gap = 0