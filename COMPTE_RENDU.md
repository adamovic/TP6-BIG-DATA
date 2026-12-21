# Compte rendu — TP6 Spark Structured Streaming et Kafka

**Sujet :** surveillance en direct d'une flotte de camions  
**Nom / groupe :** à compléter  
**Date :** à compléter

## 1. Objectif et architecture

L'objectif est de traiter en continu les mesures de camions : déceler les vitesses et températures anormales et calculer des statistiques par camion et par tranche de cinq minutes.

Les camions publient des messages JSON dans le topic Kafka `camions-bruts`. Spark lit ces messages, les décode avec un schéma, puis démarre trois requêtes indépendantes : une vue mémoire des événements, la publication des alertes vers `camions-alertes`, et une vue mémoire des statistiques. Les résultats sont consultés dans Jupyter ; Kafka UI permet de consulter le topic des alertes.

## 2. Réalisation

- Source : `kafka:9092`, topic `camions-bruts`, option `startingOffsets=latest` pour les nouvelles requêtes.
- Schéma JSON : identifiant du camion, chauffeur, vitesse, température du moteur et horodatage.
- Alertes : vitesse strictement supérieure à 120 km/h ou température strictement supérieure à 105 °C. La clé Kafka est `camion_id`.
- Statistiques : conversion de `ts` en timestamp, watermark de 10 minutes, fenêtres fixes de 5 minutes, moyenne de la vitesse et maximum de la température par camion.
- Sorties : `vue_camions` en mode `append`, `vue_stats` en mode `complete`, et topic `camions-alertes`. Le flux d'alertes dispose d'un checkpoint dédié.

## 3. Résultats attendus

Pour les cinq messages fournis, envoyés une seule fois après le démarrage des trois flux, les messages 3 et 4 donnent deux alertes pour C-207 : respectivement 125 km/h et 108,5 °C. Les autres messages ne dépassent aucun seuil.

| Fenêtre (UTC) | Camion | Vitesse moyenne | Température maximale |
|---|---|---:|---:|
| 08:30–08:35 | C-102 | 90,0 km/h | 95,0 °C |
| 08:30–08:35 | C-207 | 125,0 km/h | 98,0 °C |
| 08:35–08:40 | C-207 | 80,0 km/h | 108,5 °C |
| 08:50–08:55 | C-102 | 70,0 km/h | 90,0 °C |

Pour C-102, les vitesses 85 et 95 km/h sont dans la même fenêtre : leur moyenne est `(85 + 95) / 2 = 90 km/h`. Une fenêtre inclut son début et exclut sa fin.

**Vérification effectuée :** un test Docker avec les cinq messages du sujet a lu cinq événements, produit les quatre lignes ci-dessus et retrouvé deux alertes de clé `C-207` dans Kafka. Le test a été réalisé par script ; ajouter des captures Jupyter et Kafka UI après une exécution interactive si elles sont exigées.

## 4. Réponses aux questions

**Message envoyé avant q1.** Pour une nouvelle requête, `startingOffsets=latest` initialise la lecture à la fin des partitions au démarrage effectif de la requête. Un message déjà présent à ce moment n'est donc pas lu par q1. Avec un checkpoint existant, les offsets enregistrés priment sur cette option.

**Pourquoi plusieurs requêtes et un checkpoint dédié ?** Chaque sortie est une requête de streaming indépendante, avec son propre cycle de vie et sa progression ; `q2` et `q3` sont les variables Python qui permettent de les contrôler séparément. Le checkpoint de q2 conserve notamment sa progression pour une reprise et ne doit pas être partagé avec une autre requête ; les noms `vue_camions` et `vue_stats` identifient quant à eux les tables mémoire.

**Message très ancien et watermark.** Après observation d'un événement à 08:50, le watermark pourra avancer approximativement vers 08:40, avec un décalage lié aux micro-batches. Dans une agrégation utilisant un mode et une politique d'éviction adaptés, un événement à 08:00 peut alors être considéré comme trop tardif et ignoré. Ici, le sujet impose le mode `complete` : Spark conserve les agrégations et n'utilise pas le watermark pour supprimer leur état ; on ne doit donc pas affirmer que ce message sera nécessairement rejeté ou que la fenêtre sera fermée et supprimée. Le watermark est calculé sur le temps des événements observés, pas sur l'heure de l'ordinateur.

## 5. Conclusion

La solution relie une source Kafka à trois traitements Spark indépendants : affichage des mesures, détection d'alertes et agrégation temporelle. Le checkpoint aide à reprendre le flux d'alertes ; la publication Kafka reste susceptible de produire des doublons lors d'une reprise. Le test réalisé confirme les résultats attendus sur les données fournies.
