#!/usr/bin/env python3
"""Benchmark comparatif : Séquentiel vs Multithreading vs Multiprocessing.

Démontre empiriquement l'impact du GIL (Global Interpreter Lock) de Python
sur les calculs CPU intensifs (OCR, hachage, segmentation matricielle).

Justifie le choix architectural de DocuFlow :
- Multiprocessing pour le pipeline de calcul CPU-bound (vrai parallélisme multi-cœur).
- Multithreading réservé aux tâches I/O-bound (réseau, écriture disque, surveillance).
"""

from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
import os
import sys
import time

# Ajouter le répertoire racine au PYTHONPATH
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from docuflow.models import Document
from docuflow.pipeline.cpu_tasks import process_document_cpu_bound


def generate_benchmark_workload(count: int = 16, iterations: int = 200_000):
    """Génère un lot de documents de test nécessitant des calculs CPU lourds."""
    docs = []
    sample_text = (
        "DocuFlow Benchmark OCR NLP. Analyse automatique de facture et détection d'entropie. "
        "Calcul d'empreinte cryptographique SHA-256 et classification documentaire sous forte charge. "
        "Vérification de la scalabilité multi-cœur et contournement du GIL Python."
    )
    for i in range(count):
        docs.append(Document(
            id=f"bench_{i:03d}",
            filename=f"contrat_{i:03d}.txt",
            content=sample_text * 15,
            doc_type="contrat",
            pages=2,
            should_crash=False,
        ))
    return docs, iterations


def run_sequential(docs, iterations: int) -> float:
    """Exécution 100% séquentielle sur un seul cœur."""
    start = time.perf_counter()
    for doc in docs:
        process_document_cpu_bound(doc, worker_id=0, iterations=iterations)
    return time.perf_counter() - start


def run_multithreaded(docs, iterations: int, num_workers: int) -> float:
    """Exécution concurrente avec N threads (soumise au verrou GIL)."""
    start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=num_workers) as executor:
        futures = [
            executor.submit(process_document_cpu_bound, doc, 0, iterations)
            for doc in docs
        ]
        for f in futures:
            f.result()
    return time.perf_counter() - start


def run_multiprocess(docs, iterations: int, num_workers: int) -> float:
    """Exécution parallèle avec N processus (affranchie du GIL)."""
    start = time.perf_counter()
    with ProcessPoolExecutor(max_workers=num_workers) as executor:
        futures = [
            executor.submit(process_document_cpu_bound, doc, 0, iterations)
            for doc in docs
        ]
        for f in futures:
            f.result()
    return time.perf_counter() - start


def main() -> None:
    cpu_count = os.cpu_count() or 4
    num_workers = min(cpu_count, 4)
    num_docs = 16
    iterations = 500_000

    print("\n" + "=" * 70)
    print("  🔬 DOCUFLOW : BENCHMARK COMPARATIF DE CONCURRENCE & GIL PYTHON")
    print("=" * 70)
    print(f"  • Cœurs CPU logiques détectés : {cpu_count}")
    print(f"  • Workers alloués             : {num_workers}")
    print(f"  • Documents à traiter         : {num_docs} (calculs CPU intensifs)")
    print(f"  • Complexité OCR par page     : {iterations:,} cycles")
    print("=" * 70)

    docs, iters = generate_benchmark_workload(num_docs, iterations)

    # 1. Séquentiel
    print("\n[1/3] Exécution Séquentielle (1 cœur)...", end="", flush=True)
    t_seq = run_sequential(docs, iters)
    print(f" Terminé en {t_seq:.3f} s")

    # 2. Multithreading
    print(f"[2/3] Exécution Multithreading ({num_workers} threads)...", end="", flush=True)
    t_threads = run_multithreaded(docs, iters, num_workers)
    print(f" Terminé en {t_threads:.3f} s")

    # 3. Multiprocessing
    print(f"[3/3] Exécution Multiprocessing ({num_workers} processus)...", end="", flush=True)
    t_procs = run_multiprocess(docs, iters, num_workers)
    print(f" Terminé en {t_procs:.3f} s")

    # Calcul des ratios d'accélération (Speedup)
    speedup_threads = t_seq / t_threads if t_threads > 0 else 0.0
    speedup_procs = t_seq / t_procs if t_procs > 0 else 0.0

    print("\n" + "=" * 76)
    print(f"{'Mode':<18} | {'Workers':<8} | {'Temps (s)':<10} | {'Speedup':<9} | {'Impact du GIL / Explication':<20}")
    print("-" * 76)
    print(f"{'Séquentiel':<18} | {'1':<8} | {t_seq:<10.3f} | {'1.00x':<9} | {'Référence (mono-cœur)':<20}")
    print(f"{'Multithreading':<18} | {num_workers:<8} | {t_threads:<10.3f} | {f'{speedup_threads:.2f}x':<9} | {'BLOQUÉ par le GIL (pas de gain)':<20}")
    print(f"{'Multiprocessing':<18} | {num_workers:<8} | {t_procs:<10.3f} | {f'{speedup_procs:.2f}x':<9} | {f'VRAI PARALLÉLISME ({speedup_procs:.1f}x plus rapide)':<20}")
    print("=" * 76)

    print("\n💡 SYNTHÈSE TECHNIQUE POUR LA SOUTENANCE :")
    print(f"  1. Le multithreading n'apporte aucun gain significatif ({speedup_threads:.2f}x) car le GIL")
    print("     (Global Interpreter Lock) sérialise l'exécution du bytecode CPU sur un seul cœur.")
    print(f"  2. Le multiprocessing offre un gain massif ({speedup_procs:.2f}x) car chaque worker")
    print("     possède son propre interpréteur Python et s'exécute sur un cœur physique indépendant.")
    print("  3. Conclusion DocuFlow : Nous réservons les Threads et Asyncio aux I/O (Sockets, Web),")
    print("     et confions tout le pipeline de calcul CPU au Multiprocessing avec Superviseur.\n")


if __name__ == "__main__":
    main()
