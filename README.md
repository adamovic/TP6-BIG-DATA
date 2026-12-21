# TP6 — Spark Structured Streaming et Kafka

Ce projet surveille des camions : Spark lit leurs messages JSON depuis Kafka, publie les alertes et calcule des statistiques par fenêtre de cinq minutes. Le notebook est dans `work/tp_streaming.ipynb` ; le compte rendu est dans `COMPTE_RENDU.md`.

## Prérequis

- Docker Desktop démarré et Docker Compose disponible.
- Ports locaux 8889, 8080, 4040 et 29092 disponibles.
- Une connexion Internet au premier démarrage pour construire l’image Spark/Jupyter et télécharger le connecteur Kafka Maven correspondant à Spark 4.0.0.

## Démarrage

Depuis PowerShell dans ce dossier :

```powershell
docker compose up -d
docker compose ps
```

Attendre que Kafka soit sain et que `kafka-init` ait terminé : ce service crée les deux topics puis s'arrête normalement. Ouvrir [JupyterLab](http://localhost:8889) (jeton : `bigdata`) et [Kafka UI](http://localhost:8081). Dans Jupyter, ouvrir `work/tp_streaming.ipynb`, puis exécuter les cellules jusqu'à ce que les trois flux soient démarrés. Le premier démarrage de Spark peut prendre plusieurs minutes pour télécharger le connecteur.

Ensuite, dans PowerShell, envoyer une fois les cinq messages du sujet :

```powershell
Get-Content .\work\messages_test.jsonl | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --topic camions-bruts --bootstrap-server kafka:9092
```

Attendre quelques secondes puis exécuter les cellules de consultation du notebook. Dans Kafka UI, ouvrir **Topics > camions-alertes > Messages** : deux messages C-207 sont attendus. Les tableaux ne s'actualisent que lorsque l'on relance les cellules de consultation.

Pour envoyer les messages manuellement, lancer le producteur suivant, puis coller chaque ligne du fichier `work/messages_test.jsonl` séparément et valider avec Entrée :

```powershell
docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --topic camions-bruts --bootstrap-server kafka:9092
```

## Résultats attendus pour un envoi unique

| Début de fenêtre (UTC) | Fin (UTC) | Camion | Vitesse moyenne | Température maximale |
|---|---|---|---:|---:|
| 2026-11-13 08:30 | 08:35 | C-102 | 90,0 km/h | 95,0 °C |
| 2026-11-13 08:30 | 08:35 | C-207 | 125,0 km/h | 98,0 °C |
| 2026-11-13 08:35 | 08:40 | C-207 | 80,0 km/h | 108,5 °C |
| 2026-11-13 08:50 | 08:55 | C-102 | 70,0 km/h | 90,0 °C |

L'envoi répété ajoute des événements et peut créer des alertes en double. Les résultats dépendent aussi de l'ordre d'arrivée et de l'historique des topics. Les heures sans fuseau des messages sont interprétées ici en UTC, fuseau fixé dans le notebook pour rendre l'affichage reproductible.

## Arrêt et nouvelle expérience

Arrêter d'abord les trois requêtes avec la dernière cellule du notebook, puis :

```powershell
docker compose down
```

Les tableaux `memory` disparaissent à l'arrêt. Le checkpoint persistant de q2 se trouve dans `work/checkpoints/alertes` : au redémarrage, q2 reprend ses offsets au lieu d'appliquer `startingOffsets`. q1 et q3, nouveaux flux sans checkpoint persistant, repartent de `latest`. Pour une expérience vierge, arrêtez les flux, supprimez le dossier `work/checkpoints/alertes` et recréez les topics en supprimant les données Kafka correspondantes selon votre installation. Cela efface l'historique concerné ; ne le faites que si vous n'en avez plus besoin. Puis redémarrez les trois flux **avant** l'envoi.

Kafka garantit ici une publication au moins une fois : après une reprise, des doublons sont possibles. Ce projet est une démonstration locale et le jeton Jupyter est destiné uniquement au TP.
