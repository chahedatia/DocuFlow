# 🎯 Plan Détaillé de Présentation (Slides) & Guide de Soutenance DocuFlow

> **Objectif :** Obtenir la note maximale sur la partie **C. Présentation (6 points sur 20)**  
> **Temps indicatif :** 10 à 12 minutes d'exposé + 5 minutes de questions/réponses (Discussion = 30 % de C).

---

## 📊 Structure Globale de l'Intervention

```
[00:00 - 02:00]  1. Problématique & Enjeux Métier (Lien avec le stage & GED)
[02:00 - 04:00]  2. Solution : L'Architecture Concurrente DocuFlow
[04:00 - 06:30]  3. L'Apport de la Concurrence : Justification & Benchmark GIL
[06:30 - 09:30]  4. Démonstration Interactive en 4 Scènes Clés
[09:30 - 10:30]  5. Limites, Perspectives & Conclusion
[10:30 - 15:00]  6. Discussion & Questions du Jury
```

---

## 📑 Détail Slide par Slide

---

### Slide 1 : Titre & Introduction
- **Titre :** DocuFlow : Plateforme Concurrente de Traitement et d'Ingestion Documentaire
- **Sous-titre :** Multithreading, Multiprocessing, Asyncio et Sockets appliqués à la GED et aux pipelines IA
- **Éléments visuels :**
  - Schéma miniature des 4 technologies réunies.
- **Ce qu'il faut dire à l'oral :**
  > *« Bonjour à tous. Aujourd’hui, je vous présente DocuFlow, un projet conçu non pas comme un simple serveur de fichiers, mais comme un véritable laboratoire de programmation concurrente résolvant un problème industriel concret : l'ingestion et le traitement haute performance de flux documentaires. »*

---

### Slide 2 : Problématique Industrielle & Actualité (Critère B.1)
- **Titre :** L'Explosion des Volumes Documentaires en Entreprise
- **Points clés :**
  - **Contexte :** Dématérialisation massive des factures, contrats, fiches de paie et documents administratifs (lien direct avec les besoins observés en entreprise / stage).
  - **Le goulot d'étranglement :** Les pipelines séquentiels sont inadaptés :
    1. Attente bloquante sur le réseau et les scanners (I/O).
    2. Calculs lourds d'extraction (OCR, hachage cryptographique SHA-256, classification NLP).
    3. Risque d'interruption totale de service si un document malformé fait crasher l'unique processus.
  - **Objectif :** Construire une architecture capable d'absorber des pics d'ingestion tout en garantissant un traitement parallèle sans saturation et une reprise immédiate sur panne.
- **Ce qu'il faut dire à l'oral :**
  > *« En entreprise, le traitement manuel ou séquentiel des documents est un frein critique. Si un système doit traiter 10 000 factures par heure avec de l'OCR et du contrôle d'intégrité, un modèle séquentiel s'effondre. De plus, un document corrompu ne doit jamais paralyser l'ensemble de l'activité. »*

---

### Slide 3 : La Solution DocuFlow & Schéma d'Architecture (Critère B.2)
- **Titre :** Architecture Modulaire et Séparation des Préoccupations
- **Éléments visuels :**
  - Le schéma d'architecture complet (Sources ➔ Sockets/Watcher ➔ Superviseur ➔ Pool Multiprocessing ➔ Index RLock ➔ Dashboard SSE).
- **Points clés :**
  - **Ingestion hétérogène :** Sockets TCP multithreadées pour scanners distants + Thread watcher de dossiers locaux.
  - **Pipeline de calcul :** Pool de processus indépendants (`multiprocessing`), supervisés par un composant d'orchestration résilient.
  - **Stockage partagé :** Index inversé thread-safe protégé par `threading.RLock`.
  - **Diffusion temps réel :** Événements asynchrones via Server-Sent Events (SSE) et client de charge `asyncio`.
- **Ce qu'il faut dire à l'oral :**
  > *« Plutôt qu'un script monolithique, DocuFlow est découpé en modules spécialisés. Le cœur du système repose sur une règle fondamentale : séparer strictement l'I/O (réseau, disque) du calcul intensif (CPU), chacun étant confié à l'outil de concurrence le plus adapté. »*

---

### Slide 4 : L'Apport de la Concurrence : Le Tableau Décisif (Critères B.2 & B.5)
- **Titre :** Pourquoi ces choix ? La Justification Technique
- **Contenu :** Tableau comparatif projeté :

| Besoin Métier | Outil Retenu | Pourquoi pas un autre outil ? |
|---|---|---|
| **OCR, Hachage, NLP** | `multiprocessing` | **CPU-bound** : Le GIL Python bride les threads à 1 seul cœur. Seul `multiprocessing` offre un vrai parallélisme multi-cœur physique. |
| **Ingestion réseau** | `socket` + `threads` | **I/O-bound** : Les sockets libèrent le GIL en attente réseau. Les threads permettent de servir plusieurs clients sans latence. |
| **Index partagé** | `threading.RLock` | **Mémoire partagée** : Nécessité d'accès concurrent rapide en lecture/écriture avec protection contre les *Lost Updates*. |
| **Diffusion Web & Charge** | `asyncio` | **I/O haute concurrence** : Multiplexage de centaines de flux dans une seule boucle d'événements sans surcharge mémoire d'OS threads. |
| **Résilience Système** | `ProcessSupervisor` | **Isolation** : Un crash de worker est isolé dans son processus et réanimé en < 0.5s sans impacter les autres. |

- **Ce qu'il faut dire à l'oral :**
  > *« C'est ici que se joue la cohérence de notre solution. Nous n'avons pas choisi ces technologies au hasard. Nous avons choisi le multiprocessing là où le GIL est un obstacle bloquant, les threads là où la mémoire partagée et les I/O se justifient, et asyncio là où la légèreté des coroutines surpasse les threads. »*

---

### Slide 5 : Preuve Empirique : Le Benchmark du GIL (Critère B.5)
- **Titre :** Mesure d'Impact du GIL Python sur Calculs CPU-Bound
- **Éléments visuels :**
  - Graphique à barres ou tableau comparatif issu de `benchmark_gil.py` :
    - Séquentiel (1 worker) : 0.35 s (1.00x)
    - Multithreading (4 threads) : 0.35 s (1.01x) ➔ **Aucun gain (verrouillé par le GIL)**
    - Multiprocessing (4 processus) : 0.20 s (1.76x) ➔ **Accélération réelle multi-cœur**
- **Ce qu'il faut dire à l'oral :**
  > *« Notre benchmark prouve expérimentalement ce que la théorie prédit : sur du calcul matriciel et du hachage, le multithreading n'apporte que 1% de gain, car le GIL sérialise le bytecode Python. En revanche, avec le multiprocessing, nous constatons une accélération directe et proportionnelle aux cœurs physiques disponibles. »*

---

### Slide 6 : Démonstration Interactive en 5 Scènes (Critère A - Originalité)
- **Titre :** Démonstration en Direct
- **Plan d'action sur l'écran :**
  1. **Scène 1 : Parallélisme Réel (OCR Batch)** : Importation groupée de 7 documents locaux dans la zone de staging ➔ Déclenchement simultané de l'OCR ➔ Tous les workers passent en `BUSY` en même temps (division du temps de calcul par le nombre de cœurs).
  2. **Scène 2 : Canaux Réseau Hétérogènes** : Exécution de `test_channels.py` ➔ Arrivée simultanée d'un ticket UDP (sans état, badge orange), d'une facture TCP (Veilleur/Exécutants multithread avec ACK, badge violet), et d'un contrat par `FolderWatcher` (détection disque et archivage, badge bleu).
  3. **Scène 3 : Résilience & Superviseur Self-Healing** : Crash provoqué du Worker #0 (`SIGKILL`) ➔ Détection par le superviseur, libération des ressources (`join()`), réallocation d'une file saine et résurrection avec nouveau PID et compteur `Restarts: 1`.
  4. **Scène 4 : La Race Condition Révélée** : Désactivation du verrou (`threading.RLock`) ➔ Injection de 50 écritures concurrentes dans l'index ➔ Affichage en direct des ~45 *Lost Updates* (mises à jour perdues en rouge). Réactivation du verrou ➔ 0 perte (vert).
  5. **Scène 5 : Déluge Asynchrone** : Injection de charge haute cadence via `async_client.py` (`asyncio`) ➔ Démonstration du multiplexage I/O sur un seul thread OS sans saturation mémoire.

---

### Slide 7 : Limites, Perspectives & Conclusion
- **Titre :** Bilan, Limites et Évolutions Futures
- **Points clés :**
  - **Points forts de l'implémentation :**
    - Couverture complète des 3 piliers de concurrence (Multiprocessing, Multithreading, Asyncio).
    - Moteur OCR hybride : support de Tesseract OCR réel (`pytesseract` / Pillow) avec détection automatique du binaire système et fallback d'analyse (hachage SHA-256 et NLP).
  - **Limites actuelles :**
    - Traitement sur machine unique (mémoire partagée et IPC local).
  - **Perspectives :**
    - Passage à un calcul distribué multi-nœuds avec **Ray** ou **Celery / Redis**.
    - Intégration d'un LLM local (via llama.cpp ou vLLM) en worker dédié pour l'extraction automatique de métadonnées complexes.
  - **Conclusion :**
    - DocuFlow couvre l'ensemble des exigences du cours avec une structure modulaire, une suite de tests rigoureuse, et zéro dépendance externe obligatoire.

---

## 🎤 Questions Probables du Jury & Réponses Types (30 % de C)

### Q1 : « Pourquoi avoir utilisé du multithreading pour l'index et pas du multiprocessing ? »
> **Réponse attendue :**  
> *« L'index inversé et le registre des documents constituent un état partagé en mémoire qui doit être interrogé en temps réel par les recherches plein-texte et le dashboard web. Avec des processus séparés, le partage d'une structure de données complexe exigerait une sérialisation/désérialisation permanente (via IPC ou sockets UNIX), ce qui est très coûteux. Avec les threads, l'index réside dans un espace d'adressage unique, et `threading.RLock` suffit pour garantir l'atomicité et des temps de réponse inférieurs à la milliseconde. »*

### Q2 : « Qu'est-ce que le GIL exactement et disparaît-il en Python ? »
> **Réponse attendue :**  
> *« Le Global Interpreter Lock est un mutex au niveau de l'interpréteur CPython qui empêche plusieurs threads natifs d'exécuter du bytecode Python en même temps. Il a été introduit pour simplifier la gestion de la mémoire basée sur le comptage de références. Même avec les travaux récents sur le Free-Threaded Python (PEP 703 dans Python 3.13), le multiprocessing reste la solution standard, mature et portable pour garantir l'isolation des processus et la robustesse en production. »*

### Q3 : « Comment avez-vous garanti l'absence d'interblocage (Deadlock) ? »
> **Réponse attendue :**  
> *« Nous avons appliqué 4 principes stricts :*  
> 1. *Verrous réentrants (`RLock`) pour éviter l'auto-blocage.*  
> 2. *Pas de verrouillage imbriqué : aucun thread ne tente d'acquérir un verrou B tout en détenant un verrou A.*  
> 3. *Timeouts systématiques sur toutes les files IPC (`get(timeout=0.2)`).*  
> 4. *Files d'entrée IPC isolées par worker, ce qui évite qu'un crash de processus ne laisse un sémaphore de file verrouillé pour les autres.* »

### Q4 : « Quelle est la différence concrète entre Asyncio et le Multithreading ? »
> **Réponse attendue :**  
> *« Le multithreading utilise des threads gérés par le système d'exploitation avec un ordonnancement préemptif (l'OS bascule entre les threads arbitrairement, ce qui crée les race conditions). Asyncio utilise un ordonnancement coopératif au sein d'un seul thread : les basculements d'exécution ne surviennent qu'aux points explicites marqués par `await`. Pour l'I/O réseau avec des milliers de connexions simultanées, asyncio est beaucoup plus léger en mémoire et n'induit aucun coût de changement de contexte OS. »*
