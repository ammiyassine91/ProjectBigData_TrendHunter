

\# TrendHunter — Pipeline Big Data en temps réel



Pipeline de collecte et d'agrégation de tendances multi-sources (\*\*Bluesky\*\*, \*\*Mastodon\*\*, \*\*HackerNews\*\*) en temps réel :



`producer.py (Windows)` -> `Kafka KRaft (Podman)` -> `Spark Structured Streaming (Podman)` -> `PostgreSQL (Podman)` -> `Kibana (Visualisation)`



\## Structure du dépôt



\- `producer.py` : collecte les posts (Bluesky, Mastodon, HackerNews) et les publie dans le topic Kafka `social-posts` sur `localhost:9092`.

\- `spark\_streaming.py` : consomme le topic `social-posts`, nettoie/filtre les mots (normalisation, anti-mojibake, stop-words), agrège par fenêtre de 1 minute (`watermark` 1 minute) et écrit dans PostgreSQL (`public.trends`).

\- `sql/init\_trends.sql` : création de la table `public.trends`, des index et de la vue `v\_top\_trends\_latest`.

\- `scripts/export\_trends.ps1` : export à la demande de la dernière fenêtre en CSV (`top\_trends\_latest.csv`, ignoré par Git) et JSON (`sample\_trends.json`, suivi par Git pour les tests).

\- `sample\_trends.json` : échantillon de la sortie PostgreSQL prêt pour les tests d'intégration côté visualisation.



\## Prérequis



\- \*\*Podman Desktop\*\* (Windows)

\- \*\*Python 3.x\*\* avec les dépendances de `producer.py` (ex. `confluent-kafka`)



\## Démarrage de la stack (Windows PowerShell)



\### 1. Démarrer Kafka KRaft (double listener)

Sur Podman Desktop sous Windows, le conteneur utilise deux listeners distincts :

\- `localhost:9092` pour `producer.py` (exécuté sur l'hôte Windows)

\- `host.docker.internal:29092` pour `spark-streaming` (exécuté dans Podman)



```powershell

podman run -d --name kafka-kraft -p 9092:9092 -p 29092:29092 --add-host=host.docker.internal:host-gateway -e KAFKA\_NODE\_ID=1 -e KAFKA\_PROCESS\_ROLES=broker,controller -e KAFKA\_LISTENERS=PLAINTEXT://0.0.0.0:9092,INTERNAL://0.0.0.0:29092,CONTROLLER://0.0.0.0:9093 -e KAFKA\_ADVERTISED\_LISTENERS=PLAINTEXT://localhost:9092,INTERNAL://host.docker.internal:29092 -e KAFKA\_LISTENER\_SECURITY\_PROTOCOL\_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,INTERNAL:PLAINTEXT -e KAFKA\_INTER\_BROKER\_LISTENER\_NAME=INTERNAL -e KAFKA\_CONTROLLER\_LISTENER\_NAMES=CONTROLLER -e KAFKA\_CONTROLLER\_QUORUM\_VOTERS=1@localhost:9093 -e KAFKA\_OFFSETS\_TOPIC\_REPLICATION\_FACTOR=1 -e KAFKA\_TRANSACTION\_STATE\_LOG\_REPLICATION\_FACTOR=1 -e KAFKA\_TRANSACTION\_STATE\_LOG\_MIN\_ISR=1 docker.io/apache/kafka:latest

