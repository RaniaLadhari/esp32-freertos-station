# Station de surveillance intelligente temps réel — ESP32 + FreeRTOS

Système embarqué temps réel qui surveille la température, l'humidité et les mouvements d'une personne ou d'un équipement. Il détecte les dépassements de seuil et les chutes, gère des états d'alerte et peut être piloté à distance par MQTT. Il est supervisé par un watchdog logiciel.

> Projet simulé sur **Wokwi** : [lien du projet Wokwi](https://wokwi.com/projects/481844165686285313)

### Démonstration

**Chute déclenchée à distance → passage en ALARME**

![Chute et alarme via MQTT](mqtt-seuil.png.png)

**Changement du seuil à distance (MQTTBox → ESP32)**

![Commande seuil via MQTT](mqtt-chute.png.png)

---

## Fonctionnalités

- **Détection de chute à 100 Hz** (MPU6050) : chute libre, puis impact, puis immobilité
- **Machine à états d'alerte** : `NORMAL` → `AVERTISSEMENT` → `ALARME` → `DEFAUT`
- **Watchdog de supervision** : chaque tâche envoie un signal de vie. Une tâche figée fait passer le système en DEFAUT, puis un redémarrage automatique a lieu au bout de 12 s
- **MQTT bidirectionnel** : publication de la télémétrie et des alertes, réception de commandes
- **Console série** : commandes `etat`, `seuil`, `ack`, `stats`…
- **Mesures temps réel** : temps d'exécution, gigue et échéances manquées de la tâche à 100 Hz, pile libre et charge CPU par tâche
- **Paramètres persistants** : seuil et compteur de redémarrages stockés en flash (NVS)

---

## Matériel

| Composant | Rôle | Liaison |
|---|---|---|
| ESP32 DevKit C | Microcontrôleur double cœur | — |
| DHT22 | Température / humidité | 1 fil (GPIO 15) |
| MPU6050 | Accéléromètre 3 axes | I²C (GPIO 21/22) |
| OLED SSD1306 128×64 | Affichage | I²C (même bus) |
| Buzzer + LED | Signalisation | GPIO 4 / GPIO 2 |
| Bouton | Acquittement de l'alarme | GPIO 13 (interruption) |

---

## Architecture logicielle

```
                 ┌──────────────┐ xQueueOverwrite ┌───────────┐
  MPU6050 ──I²C──│ IMU (P5)     │────────────────▶│ AFFICH(P2)│──I²C── OLED
   100 Hz        │ détec. chute │   imuMailbox    └───────────┘
                 └──────┬───────┘                       ▲ envMailbox
                        │ EV_FALL                       │
  DHT22 ────────▶┌──────┴───────┐  commQueue      ┌─────┴─────┐
                 │ ENV (P3)     │────────────────▶│ COMM (P1) │◀─▶ MQTT
                 └──────┬───────┘                 └─────┬─────┘
                        │ EV_TEMP_HIGH                  │ cmdQueue
                        ▼                               ▼
  Bouton ─ISR──▶ [ Event group sysEvents ]        ┌───────────┐
  (EV_ACK)              │                         │CONSOLE(P1)│◀── Série
                        ▼                         └───────────┘
                 ┌──────────────┐ notification   ┌───────────┐
                 │ SUPERV (P4)  │───────────────▶│ ALARME(P4)│── LED / buzzer
                 │ machine état │                └───────────┘
                 └──────────────┘
  Timer logiciel (4 s) ──▶ vérifie [ Event group hbGroup ] (heartbeats des 7 tâches)
```

| Tâche | Priorité | Cœur | Période / déclenchement |
|---|---|---|---|
| IMU | 5 | 1 | 10 ms (`xTaskDelayUntil`) |
| SUPERV | 4 | 1 | Event group (fronts) + 200 ms |
| ALARME | 4 | 1 | Notification de tâche |
| ENV | 3 | 1 | 2 s |
| AFFICH | 2 | 1 | 250 ms |
| COMM | 1 | 0 | File de messages + Wi-Fi/MQTT |
| CONSOLE | 1 | 0 | Port série + file de commandes |

### Mécanismes FreeRTOS utilisés

| Mécanisme | Utilisation |
|---|---|
| Event groups | Événements système (niveaux et fronts) et heartbeats |
| Files de messages | Télémétrie et alertes vers COMM, commandes vers CONSOLE |
| Mailbox (`xQueueOverwrite`) | Dernière mesure IMU et environnement |
| Mutex | Bus I²C partagé (MPU6050 + OLED) et port série |
| Notification de tâche | SUPERV → ALARME (nouvel état) |
| Timer logiciel | Watchdog de supervision |
| ISR → tâche | `xEventGroupSetBitsFromISR` (bouton) |
| Section critique | Seuil partagé (`portENTER_CRITICAL`) |

### Machine à états

| État | Condition | Signal |
|---|---|---|
| NORMAL | Aucun événement | — |
| AVERTISSEMENT | Température > seuil | LED lente (1 Hz) |
| ALARME | Chute détectée, ou température > seuil pendant plus de 10 s | LED rapide + buzzer |
| DEFAUT | Tâche muette (watchdog) ou capteur HS | Double flash LED |

L'acquittement se fait par le bouton, la commande `ack` ou MQTT.

---

## MQTT

Broker : `broker.hivemq.com:1883`. Les topics sont uniques par carte et s'affichent au démarrage.

| Topic | Sens | Contenu |
|---|---|---|
| `isi-station/<id>/telemetrie` | ESP32 → | `temps_ms,temp_C,hum_pct,g,etat,seuil_C` |
| `isi-station/<id>/alertes` | ESP32 → | Changements d'état, chutes, acquittements |
| `isi-station/<id>/cmd` | → ESP32 | Mêmes commandes que la console |

---

## Commandes

| Commande | Effet |
|---|---|
| `aide` | Liste des commandes |
| `etat` | État du système et des événements |
| `seuil [valeur]` | Lire ou modifier le seuil (sauvegardé en flash) |
| `ack` | Acquitter l'alarme |
| `chute` | Simuler une chute |
| `bloque <tache> <s>` | Figer une tâche (test du watchdog) |
| `stats` | Statistiques temps réel |
| `reset` | Remise à zéro des statistiques |

---

## Tests réalisés

| Test | Procédure | Résultat attendu |
|---|---|---|
| Avertissement → alarme | DHT22 > 30 °C | AVERTISSEMENT, puis ALARME après 10 s |
| Acquittement | Bouton ou `ack` | Arrêt de l'alarme |
| Détection de chute | MPU6050 : 0 g → > 2 g → 1 g stable | « CHUTE DETECTEE », ALARME |
| Watchdog | `bloque imu 9` | DEFAUT « KO: IMU », puis retour à NORMAL |
| Redémarrage | `bloque env 20` | Redémarrage automatique (3 fenêtres de 4 s sans signe de vie) |
| Commande distante | `seuil 25` publié sur `.../cmd` | Seuil modifié et conservé après redémarrage |
| Protection I²C | Mutex retiré (test) | Erreurs ou affichage corrompu → mutex nécessaire |

### Résultats (`stats`)

```
(coller ici la sortie de la commande stats)
```

---

## Lancer le projet

1. Ouvrir le [projet Wokwi](https://wokwi.com/projects/481844165686285313), ou créer un projet ESP32 et y copier `sketch.ino`, `diagram.json` et `libraries.txt`
2. Démarrer la simulation
3. Taper `aide` dans le moniteur série

---

## Technologies

ESP32 · FreeRTOS · C/C++ (Arduino) · I²C · MQTT · Wokwi
