# Partie B — Exclusion mutuelle distribuée

`LamportDistributedMutex.java` est une simulation autonome qui complète la
Partie A sans modifier son fichier.

## Compilation et exécution

Depuis la racine `LamportSimulation` :

```powershell
New-Item -ItemType Directory -Force bin\partieB
javac -encoding UTF-8 -d bin\partieB PartieB\LamportDistributedMutex.java
java -cp bin\partieB LamportDistributedMutex
```

Les arguments sont facultatifs :

```text
LamportDistributedMutex [nombreProcessus] [tours] [probabilitePanne] [probabilitePerte]
```

Les probabilités sont des nombres de `0.0` à `1.0`. Exemple avec 5 processus,
2 demandes par processus, 20 % de chance de panne par processus et 10 % de
perte par tentative réseau :

```powershell
java -cp bin\partieB LamportDistributedMutex 5 2 0.20 0.10
```

Chaque processus a indépendamment la probabilité configurée de tomber en panne
pendant la simulation. Les paquets perdus sont retentés jusqu'à livraison ou
jusqu'à 10 tentatives. Une requête expire après 12 secondes si elle ne peut pas
aboutir. Les pertes, tentatives, abandons, pannes, demandes expirées et temps
d'attente moyen sont reportés à la fin. Le compteur de messages compte les
tentatives réseau, y compris les retransmissions.

La file locale est affichée lors de chaque ajout ou retrait de demande. Le
canal conserve l'ordre FIFO entre chaque paire de processus, malgré les délais
aléatoires. Le simulateur connaît les pannes et retire le processus défaillant
des files locales : c'est un détecteur de panne centralisé pour les besoins du
TP, pas un mécanisme de consensus distribué.

## Graphe du nombre de messages

Le mode benchmark effectue une demande par processus, sans panne ni perte, pour
des tailles de 2 à 10 processus par défaut :

```powershell
java -cp bin\partieB LamportDistributedMutex --graph
```

On peut préciser le nombre maximal de processus, par exemple `--graph 8`. Le
graphe textuel est construit à partir des messages effectivement transmis.
Sans perte ni retransmission, chaque demande produit un REQUEST, un REPLY et un
RELEASE vers chacun des autres processus, soit `3 × N × (N - 1)` messages.

## Concepts clés des architectures distribuées

| Concept | Rôle dans cette simulation |
|---|---|
| Processus / nœud | Exécute une demande indépendamment et ne partage pas directement son horloge. |
| Message | Transporte un type, un horodatage Lamport, un émetteur et un identifiant de demande. |
| Horloge logique | À l'envoi, elle est incrémentée ; à la réception, elle devient `max(local, reçu) + 1`. |
| Canal réseau | Simule délai, perte de paquets, retransmission et ordre FIFO par paire de nœuds. |
| REQUEST | Annonce une demande d'accès à la section critique. |
| REPLY | Confirme la réception d'une demande. |
| RELEASE | Retire une demande après sa fin ou son expiration. |
| Ordre total | Trie les demandes par horodatage, puis par identifiant de processus. |
| Exclusion mutuelle | Seul le processus en tête de file, ayant reçu les réponses des nœuds actifs, entre en SC. |
| Panne | Rend un processus indisponible ; le simulateur l'exclut et purge ses demandes. |
| Perte de message | Une tentative peut être perdue ; les tentatives sont comptées et retransmises. |
| Temps d'attente | Mesuré entre l'émission d'une demande et l'entrée effective en SC. |
| Compteur de messages | Compte toutes les transmissions, retransmissions comprises. |
