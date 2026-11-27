/*
 * =====================================================================
 *  Station de surveillance intelligente temps réel
 *  ESP32 + FreeRTOS — simulation Wokwi
 * =====================================================================
 *
 *  7 tâches :
 *    IMU      (prio 5, cœur 1) : MPU6050 à 100 Hz + détection de chute
 *    SUPERV   (prio 4, cœur 1) : machine à états NORMAL/AVERTISSEMENT/ALARME/DEFAUT
 *    ALARME   (prio 4, cœur 1) : LED + buzzer selon l'état (notification de tâche)
 *    ENV      (prio 3, cœur 1) : DHT22 toutes les 2 s + télémétrie
 *    AFFICH   (prio 2, cœur 1) : écran OLED SSD1306
 *    COMM     (prio 1, cœur 0) : Wi-Fi + MQTT (publication et réception de commandes)
 *    CONSOLE  (prio 1, cœur 0) : commandes série / MQTT, statistiques
 *
 *  Mécanismes FreeRTOS utilisés :
 *    - Event group "sysEvents" : événements de niveau (temp. haute, capteur HS,
 *      Wi-Fi, MQTT, défaut watchdog) et de front (chute, acquittement)
 *    - Event group "hbGroup"   : signaux de vie (heartbeat) de chaque tâche
 *    - Timer logiciel          : watchdog de supervision (redémarre si blocage)
 *    - Files "mailbox" (xQueueOverwrite) : dernière mesure IMU / environnement
 *    - Files de messages       : télémétrie/alertes vers COMM, commandes vers CONSOLE
 *    - Mutex                   : bus I2C (MPU6050 + OLED) et port série
 *    - Notification de tâche   : SUPERV -> ALARME (nouvel état)
 *    - Interruption bouton     : xEventGroupSetBitsFromISR (acquittement)
 *    - NVS (Preferences)       : seuil et compteur de resets conservés en flash
 * =====================================================================
 */

#include <Arduino.h>
#include <Wire.h>
#include <Preferences.h>
#include <DHTesp.h>
#include <Adafruit_GFX.h>
#include <Adafruit_SSD1306.h>
#include <Adafruit_MPU6050.h>
#include <Adafruit_Sensor.h>
#include <WiFi.h>
#include <PubSubClient.h>

// ============================ Options ================================
#define ENABLE_MQTT 1

const char *WIFI_SSID   = "Wokwi-GUEST";
const char *WIFI_PASS   = "";
const char *MQTT_BROKER = "broker.hivemq.com";

// ============================ Broches ================================
#define PIN_DHT     15
#define PIN_LED     2
#define PIN_BUZZER  4
#define PIN_BUTTON  13

// ============================ Paramètres =============================
#define IMU_PERIOD_MS        10      // 100 Hz
#define ENV_PERIOD_MS        2000
#define DISPLAY_PERIOD_MS    250
#define WD_PERIOD_MS         4000    // fenêtre du watchdog de supervision
#define WD_RESET_COUNT       3       // 3 fenêtres ratées (12 s) -> redémarrage

#define THRESHOLD_MIN        20.0f
#define THRESHOLD_MAX        50.0f
#define TEMP_HYST            0.5f    // hystérésis sur le seuil
#define TEMP_ALARM_DELAY_MS  10000   // avertissement -> alarme après 10 s

// Détection de chute (valeurs élargies pour la manipulation des curseurs Wokwi ;
// sur une vraie carte : fenêtre d'impact ~1 s, impact > 2,5 g)
#define FF_G                 0.4f    // chute libre : |g| < 0,4 g
#define FF_MIN_SAMPLES       5       // pendant au moins 50 ms
#define IMPACT_G             2.0f    // impact : |g| > 2 g
#define IMPACT_WINDOW_MS     4000
#define STILL_TOL_G          0.3f    // immobilité : |g - 1| < 0,3 g
#define STILL_WINDOW_MS      3000
#define STILL_RATIO          0.6f

// ============================ Types ==================================
enum SysState : uint8_t { ST_NORMAL, ST_WARNING, ST_ALARM, ST_FAULT };
const char *STATE_NAMES[] = { "NORMAL", "AVERTISSEMENT", "ALARME", "DEFAUT" };

enum TaskId : uint8_t { T_IMU, T_ENV, T_SUP, T_ALARM, T_DISP, T_COMM, T_CONSOLE, T_COUNT };
const char *TASK_NAMES[T_COUNT] = { "IMU", "ENV", "SUPERV", "ALARME", "AFFICH", "COMM", "CONSOLE" };
#define HB_ALL ((EventBits_t)((1 << T_COUNT) - 1))

// Bits de sysEvents
#define EV_TEMP_HIGH    (1 << 0)   // niveau
#define EV_SENSOR_FAIL  (1 << 1)   // niveau
#define EV_WIFI_UP      (1 << 2)   // niveau
#define EV_MQTT_UP      (1 << 3)   // niveau
#define EV_HB_FAULT     (1 << 4)   // niveau
#define EV_FALL         (1 << 8)   // front (consommé par SUPERV)
#define EV_ACK          (1 << 9)   // front (consommé par SUPERV)

enum MsgType : uint8_t { MSG_TELEMETRY, MSG_ALERT };

typedef struct { float ax, ay, az, g; } ImuData_t;
typedef struct { float temperature, humidity; bool valid; } EnvData_t;
typedef struct { uint8_t type; char text[112]; } Msg_t;
typedef struct { char text[48]; } Cmd_t;

// ============================ Globals ================================
DHTesp dht;
Adafruit_SSD1306 oled(128, 64, &Wire, -1);
Adafruit_MPU6050 mpu;
bool mpuOk = false;
Preferences prefs;

#if ENABLE_MQTT
WiFiClient espClient;
PubSubClient mqtt(espClient);
#endif
char clientId[32], topicTele[64], topicAlert[64], topicCmd[64];

EventGroupHandle_t sysEvents, hbGroup;
QueueHandle_t imuMailbox, envMailbox, commQueue, cmdQueue;
SemaphoreHandle_t i2cMutex, serialMutex;
TimerHandle_t wdTimer;
TaskHandle_t hTask[T_COUNT];

volatile SysState sysState = ST_NORMAL;
volatile uint32_t missingMask = 0;
volatile uint32_t wdMissCount = 0;
volatile uint32_t blockReqMs[T_COUNT] = { 0 };

// Statistiques
volatile uint32_t fallCount = 0;
volatile uint32_t imuMissed = 0;
volatile uint32_t imuMaxExecUs = 0;
volatile uint32_t imuMaxJitterUs = 0;

// Seuil partagé (section critique)
portMUX_TYPE cfgMux = portMUX_INITIALIZER_UNLOCKED;
float tempThreshold = 30.0f;

// ============================ Utilitaires ============================
float getThreshold() {
  portENTER_CRITICAL(&cfgMux);
  float t = tempThreshold;
  portEXIT_CRITICAL(&cfgMux);
  return t;
}

void setThreshold(float t) {
  portENTER_CRITICAL(&cfgMux);
  tempThreshold = t;
  portEXIT_CRITICAL(&cfgMux);
  prefs.putFloat("seuil", t);          // conservé après redémarrage
}

// Affichage série protégé par mutex (plusieurs tâches écrivent)
void logMsg(const char *fmt, ...) {
  char buf[160];
  va_list ap;
  va_start(ap, fmt);
  vsnprintf(buf, sizeof(buf), fmt, ap);
  va_end(ap);
  if (serialMutex && xSemaphoreTake(serialMutex, pdMS_TO_TICKS(50)) == pdTRUE) {
    Serial.println(buf);
    xSemaphoreGive(serialMutex);
  } else {
    Serial.println(buf);
  }
}

// Envoi d'un message vers la tâche COMM (série + MQTT)
void postMsg(uint8_t type, const char *fmt, ...) {
  Msg_t m;
  m.type = type;
  va_list ap;
  va_start(ap, fmt);
  vsnprintf(m.text, sizeof(m.text), fmt, ap);
  va_end(ap);
  xQueueSend(commQueue, &m, 0);
}

inline void heartbeat(TaskId id) {
  xEventGroupSetBits(hbGroup, (EventBits_t)(1 << id));
}

// Commande de test "bloque <tache> <s>" : simule une tâche figée
bool checkBlockRequest(TaskId id) {
  uint32_t ms = blockReqMs[id];
  if (ms == 0) return false;
  blockReqMs[id] = 0;
  logMsg("# Test : tache %s bloquee pendant %lu ms", TASK_NAMES[id], (unsigned long)ms);
  vTaskDelay(pdMS_TO_TICKS(ms));
  return true;
}

// ============================ Interruption ===========================
// Bouton = acquittement de l'alarme. L'ISR ne fait que lever un bit.
void IRAM_ATTR onButton() {
  static uint32_t last = 0;
  uint32_t now = xTaskGetTickCountFromISR();
  if (now - last < pdMS_TO_TICKS(250)) return;   // anti-rebond
  last = now;
  BaseType_t woken = pdFALSE;
  xEventGroupSetBitsFromISR(sysEvents, EV_ACK, &woken);
  portYIELD_FROM_ISR(woken);
}

// ============================ Watchdog ===============================
// Callback du timer logiciel : vérifie que chaque tâche a donné signe de vie.
void watchdogCallback(TimerHandle_t t) {
  // xEventGroupClearBits renvoie la valeur AVANT effacement -> lecture atomique
  EventBits_t bits = xEventGroupClearBits(hbGroup, HB_ALL);
  uint32_t missing = HB_ALL & ~bits;
  missingMask = missing;

  if (missing) {
    xEventGroupSetBits(sysEvents, EV_HB_FAULT);
    if (++wdMissCount >= WD_RESET_COUNT) {
      Serial.println("!!! WATCHDOG : tache bloquee trop longtemps -> redemarrage");
      Serial.flush();
      esp_restart();
    }
  } else {
    wdMissCount = 0;
    xEventGroupClearBits(sysEvents, EV_HB_FAULT);
  }
}

// ============================ Tâche IMU ==============================
void ImuTask(void *pv) {
  enum { F_IDLE, F_WAIT_IMPACT, F_CHECK_STILL } fs = F_IDLE;
  uint32_t phaseStart = 0;
  int ffCount = 0, stillOk = 0, stillTotal = 0;
  ImuData_t d = { 0, 0, 0, 1.0f };

  TickType_t lastWake = xTaskGetTickCount();
  uint32_t lastUs = micros();
  bool skipJitter = true;

  for (;;) {
    if (checkBlockRequest(T_IMU)) { lastWake = xTaskGetTickCount(); skipJitter = true; }

    uint32_t t0 = micros();
    uint32_t period = t0 - lastUs;
    lastUs = t0;

    // Lecture du MPU6050 (bus I2C partagé -> mutex, attente max 5 ms)
    bool ok = false;
    if (mpuOk && xSemaphoreTake(i2cMutex, pdMS_TO_TICKS(5)) == pdTRUE) {
      sensors_event_t a, g, t;
      mpu.getEvent(&a, &g, &t);
      xSemaphoreGive(i2cMutex);
      d.ax = a.acceleration.x;
      d.ay = a.acceleration.y;
      d.az = a.acceleration.z;
      d.g  = sqrtf(d.ax * d.ax + d.ay * d.ay + d.az * d.az) / 9.80665f;
      ok = true;
    }

    if (ok) {
      xQueueOverwrite(imuMailbox, &d);   // mailbox : toujours la dernière valeur

      // --- Machine à états de détection de chute ---
      uint32_t nowMs = millis();
      switch (fs) {
        case F_IDLE:
          if (d.g < FF_G) {
            if (++ffCount >= FF_MIN_SAMPLES) { fs = F_WAIT_IMPACT; phaseStart = nowMs; }
          } else {
            ffCount = 0;
          }
          break;

        case F_WAIT_IMPACT:
          if (d.g > IMPACT_G) {
            fs = F_CHECK_STILL; phaseStart = nowMs; stillOk = stillTotal = 0;
          } else if (nowMs - phaseStart > IMPACT_WINDOW_MS) {
            fs = F_IDLE; ffCount = 0;
          }
          break;

        case F_CHECK_STILL:
          stillTotal++;
          if (fabsf(d.g - 1.0f) < STILL_TOL_G) stillOk++;
          if (nowMs - phaseStart > STILL_WINDOW_MS) {
            if (stillOk > stillTotal * STILL_RATIO) {
              fallCount++;
              xEventGroupSetBits(sysEvents, EV_FALL);
            }
            fs = F_IDLE; ffCount = 0;
          }
          break;
      }
    }

    // --- Mesures temps réel ---
    uint32_t exec = micros() - t0;
    if (exec > imuMaxExecUs) imuMaxExecUs = exec;
    if (!skipJitter) {
      int32_t jitter = (int32_t)period - IMU_PERIOD_MS * 1000;
      if (jitter < 0) jitter = -jitter;
      if ((uint32_t)jitter > imuMaxJitterUs) imuMaxJitterUs = jitter;
    }
    skipJitter = false;

    heartbeat(T_IMU);

    // Période stricte de 10 ms ; si l'échéance est déjà passée -> comptée comme manquée
    if (xTaskDelayUntil(&lastWake, pdMS_TO_TICKS(IMU_PERIOD_MS)) == pdFALSE) {
      imuMissed++;
      lastWake = xTaskGetTickCount();   // resynchronisation
    }
  }
}

// ============================ Tâche ENV ==============================
void EnvTask(void *pv) {
  int failCount = 0;
  EnvData_t e = { NAN, NAN, false };
  TickType_t lastWake = xTaskGetTickCount();

  for (;;) {
    if (checkBlockRequest(T_ENV)) lastWake = xTaskGetTickCount();

    TempAndHumidity th = dht.getTempAndHumidity();
    e.valid = !(isnan(th.temperature) || isnan(th.humidity));

    if (e.valid) {
      failCount = 0;
      e.temperature = th.temperature;
      e.humidity = th.humidity;
      xEventGroupClearBits(sysEvents, EV_SENSOR_FAIL);

      float thr = getThreshold();
      if (e.temperature > thr)                  xEventGroupSetBits(sysEvents, EV_TEMP_HIGH);
      else if (e.temperature < thr - TEMP_HYST) xEventGroupClearBits(sysEvents, EV_TEMP_HIGH);
    } else if (++failCount >= 3) {
      xEventGroupSetBits(sysEvents, EV_SENSOR_FAIL);
    }

    xQueueOverwrite(envMailbox, &e);

    // Télémétrie CSV : temps, temp, hum, |g|, état, seuil
    ImuData_t im = { 0, 0, 0, 0 };
    xQueuePeek(imuMailbox, &im, 0);
    postMsg(MSG_TELEMETRY, "%lu,%.1f,%.1f,%.2f,%s,%.1f",
            (unsigned long)millis(), e.temperature, e.humidity, im.g,
            STATE_NAMES[sysState], getThreshold());

    heartbeat(T_ENV);
    vTaskDelayUntil(&lastWake, pdMS_TO_TICKS(ENV_PERIOD_MS));
  }
}

// ============================ Tâche SUPERVISEUR ======================
void SupervisorTask(void *pv) {
  bool fallLatched = false;
  bool tempAcked = false;
  uint32_t tempHighSince = 0;
  SysState last = ST_NORMAL;

  for (;;) {
    checkBlockRequest(T_SUP);

    // Événements de front : attente bloquante (max 200 ms), effacés à la lecture
    EventBits_t edge = xEventGroupWaitBits(sysEvents, EV_FALL | EV_ACK,
                                           pdTRUE, pdFALSE, pdMS_TO_TICKS(200));
    // Événements de niveau : simple lecture
    EventBits_t lvl = xEventGroupGetBits(sysEvents);
    uint32_t now = millis();

    if (edge & EV_FALL) {
      fallLatched = true;
      postMsg(MSG_ALERT, "CHUTE DETECTEE (total : %lu)", (unsigned long)fallCount);
    }
    if (edge & EV_ACK) {
      if (fallLatched || tempHighSince) postMsg(MSG_ALERT, "Alarme acquittee");
      fallLatched = false;
      if (tempHighSince) tempAcked = true;
    }

    if (lvl & EV_TEMP_HIGH) {
      if (tempHighSince == 0) tempHighSince = now ? now : 1;
    } else {
      tempHighSince = 0;
      tempAcked = false;
    }

    // Priorité : DEFAUT > ALARME > AVERTISSEMENT > NORMAL
    SysState s = ST_NORMAL;
    if (lvl & (EV_HB_FAULT | EV_SENSOR_FAIL)) {
      s = ST_FAULT;
    } else if (fallLatched ||
               (tempHighSince && !tempAcked && now - tempHighSince > TEMP_ALARM_DELAY_MS)) {
      s = ST_ALARM;
    } else if (tempHighSince) {
      s = ST_WARNING;
    }

    if (s != last) {
      sysState = s;
      xTaskNotify(hTask[T_ALARM], s, eSetValueWithOverwrite);

      char detail[64] = "";
      if (s == ST_FAULT) {
        if (lvl & EV_SENSOR_FAIL) {
          strcpy(detail, " (capteur DHT22 HS)");
        } else {
          strcpy(detail, " (taches muettes :");
          for (int i = 0; i < T_COUNT; i++)
            if (missingMask & (1 << i)) { strcat(detail, " "); strcat(detail, TASK_NAMES[i]); }
          strcat(detail, ")");
        }
      }
      postMsg(MSG_ALERT, "Etat : %s -> %s%s", STATE_NAMES[last], STATE_NAMES[s], detail);
      last = s;
    }

    heartbeat(T_SUP);
  }
}

// ============================ Tâche ALARME ===========================
void AlarmTask(void *pv) {
  uint32_t st = ST_NORMAL;
  uint32_t step = 0;
  bool buzzerOn = false;

  for (;;) {
    checkBlockRequest(T_ALARM);

    uint32_t v;
    if (xTaskNotifyWait(0, 0xFFFFFFFF, &v, pdMS_TO_TICKS(100)) == pdTRUE) {
      st = v;
      step = 0;
    }
    step++;

    bool led = false, buz = false;
    switch (st) {
      case ST_WARNING: led = (step % 10) < 5;                     break; // 1 Hz lent
      case ST_ALARM:   led = step & 1; buz = (step % 4) < 2;      break; // rapide + buzzer
      case ST_FAULT:   { uint32_t p = step % 20; led = (p == 0 || p == 2); } break; // double flash
      default:                                                     break;
    }

    digitalWrite(PIN_LED, led ? HIGH : LOW);
    if (buz != buzzerOn) {
      if (buz) tone(PIN_BUZZER, 2000); else noTone(PIN_BUZZER);
      buzzerOn = buz;
    }

    heartbeat(T_ALARM);
  }
}

// ============================ Tâche AFFICHAGE ========================
void DisplayTask(void *pv) {
  ImuData_t im = { 0, 0, 0, 0 };
  EnvData_t e = { NAN, NAN, false };

  for (;;) {
    checkBlockRequest(T_DISP);

    xQueuePeek(imuMailbox, &im, 0);
    xQueuePeek(envMailbox, &e, 0);
    SysState s = sysState;
    EventBits_t lvl = xEventGroupGetBits(sysEvents);

    if (xSemaphoreTake(i2cMutex, pdMS_TO_TICKS(100)) == pdTRUE) {
      oled.clearDisplay();

      // Bandeau d'état (inversé)
      oled.fillRect(0, 0, 128, 12, SSD1306_WHITE);
      oled.setTextColor(SSD1306_BLACK);
      oled.setTextSize(1);
      oled.setCursor(2, 2);
      oled.print(STATE_NAMES[s]);
      oled.setCursor(100, 2);
      oled.print((lvl & EV_MQTT_UP) ? "MQTT" : ((lvl & EV_WIFI_UP) ? "WiFi" : " -- "));

      oled.setTextColor(SSD1306_WHITE);
      oled.setTextSize(2);
      oled.setCursor(0, 16);
      if (e.valid) oled.printf("%.1fC %2.0f%%", e.temperature, e.humidity);
      else         oled.print("DHT ERR");

      oled.setTextSize(1);
      oled.setCursor(0, 38);
      oled.printf("Seuil %.0fC  |g| %.2f", getThreshold(), im.g);

      oled.setCursor(0, 50);
      if (s == ST_FAULT && (lvl & EV_SENSOR_FAIL)) {
        oled.print("Capteur DHT22 HS");
      } else if (s == ST_FAULT && missingMask) {
        oled.print("KO:");
        for (int i = 0; i < T_COUNT; i++)
          if (missingMask & (1 << i)) { oled.print(' '); oled.print(TASK_NAMES[i]); }
      } else {
        oled.printf("Chutes:%lu Miss:%lu", (unsigned long)fallCount, (unsigned long)imuMissed);
      }

      oled.display();
      xSemaphoreGive(i2cMutex);
    }

    heartbeat(T_DISP);
    vTaskDelay(pdMS_TO_TICKS(DISPLAY_PERIOD_MS));
  }
}

// ============================ Tâche COMM =============================
#if ENABLE_MQTT
// Appelé dans mqtt.loop() (contexte de COMM) : on transmet la commande à CONSOLE
void mqttCallback(char *topic, byte *payload, unsigned int len) {
  Cmd_t c;
  size_t n = len < sizeof(c.text) - 1 ? len : sizeof(c.text) - 1;
  memcpy(c.text, payload, n);
  c.text[n] = 0;
  xQueueSend(cmdQueue, &c, 0);
}
#endif

void CommTask(void *pv) {
  Msg_t m;
#if ENABLE_MQTT
  uint32_t lastWifiTry = 0, lastMqttTry = 0;
  bool wifiStarted = false;
  mqtt.setServer(MQTT_BROKER, 1883);
  mqtt.setCallback(mqttCallback);
  mqtt.setSocketTimeout(2);
#endif

  for (;;) {
    checkBlockRequest(T_COMM);

#if ENABLE_MQTT
    uint32_t now = millis();
    if (WiFi.status() != WL_CONNECTED) {
      xEventGroupClearBits(sysEvents, EV_WIFI_UP | EV_MQTT_UP);
      if (!wifiStarted || now - lastWifiTry > 10000) {
        WiFi.begin(WIFI_SSID, WIFI_PASS, 6);     // non bloquant
        wifiStarted = true;
        lastWifiTry = now;
      }
    } else {
      xEventGroupSetBits(sysEvents, EV_WIFI_UP);
      if (!mqtt.connected()) {
        xEventGroupClearBits(sysEvents, EV_MQTT_UP);
        if (now - lastMqttTry > 5000) {
          lastMqttTry = now;
          heartbeat(T_COMM);                       // la connexion peut prendre ~2 s
          if (mqtt.connect(clientId)) {
            mqtt.subscribe(topicCmd);
            xEventGroupSetBits(sysEvents, EV_MQTT_UP);
            logMsg("# MQTT connecte (%s)", MQTT_BROKER);
          }
        }
      } else {
        mqtt.loop();
      }
    }
#endif

    if (xQueueReceive(commQueue, &m, pdMS_TO_TICKS(100)) == pdTRUE) {
      if (m.type == MSG_ALERT) logMsg("! %s", m.text);
      else                     logMsg("%s", m.text);
#if ENABLE_MQTT
      if (mqtt.connected())
        mqtt.publish(m.type == MSG_ALERT ? topicAlert : topicTele, m.text);
#endif
    }

    heartbeat(T_COMM);
  }
}

// ============================ Commandes ==============================
void printStats() {
  logMsg("========== STATISTIQUES ==========");
  logMsg("Etat : %s | Seuil : %.1f C | Chutes : %lu",
       STATE_NAMES[sysState], getThreshold(), (unsigned long)fallCount);
  logMsg("IMU 100 Hz : exec max %lu us | gigue max %lu us | echeances manquees %lu",
       (unsigned long)imuMaxExecUs, (unsigned long)imuMaxJitterUs, (unsigned long)imuMissed);
  logMsg("Files : comm %u/8 | cmd %u/4 | Heap libre : %lu octets",
       (unsigned)uxQueueMessagesWaiting(commQueue), (unsigned)uxQueueMessagesWaiting(cmdQueue),
       (unsigned long)ESP.getFreeHeap());
  logMsg("Resets watchdog depuis l'installation : %lu", (unsigned long)prefs.getUInt("wdresets", 0));
  logMsg("Pile libre minimale par tache :");
  for (int i = 0; i < T_COUNT; i++)
    logMsg("  %-8s %u octets", TASK_NAMES[i], (unsigned)uxTaskGetStackHighWaterMark(hTask[i]));

#if (configGENERATE_RUN_TIME_STATS == 1) && (configUSE_STATS_FORMATTING_FUNCTIONS > 0)
  static char buf[1024];
  vTaskGetRunTimeStats(buf);
  if (xSemaphoreTake(serialMutex, pdMS_TO_TICKS(100)) == pdTRUE) {
    Serial.println("Charge CPU par tache :");
    Serial.print(buf);
    xSemaphoreGive(serialMutex);
  }
#endif
  logMsg("==================================");
}

void handleCommand(char *cmd, const char *src) {
  for (char *p = cmd; *p; ++p) *p = tolower(*p);
  char *arg = strchr(cmd, ' ');
  if (arg) { *arg++ = 0; while (*arg == ' ') arg++; }

  if (!strcmp(cmd, "aide") || !strcmp(cmd, "help")) {
    logMsg("Commandes :");
    logMsg("  etat                  etat du systeme");
    logMsg("  seuil [valeur]        lire / changer le seuil de temperature (%.0f-%.0f)", THRESHOLD_MIN, THRESHOLD_MAX);
    logMsg("  ack                   acquitter l'alarme (= bouton)");
    logMsg("  chute                 simuler une chute");
    logMsg("  bloque <tache> <s>    figer une tache (test du watchdog)");
    logMsg("  stats                 statistiques temps reel");
    logMsg("  reset                 remettre les statistiques a zero");
    logMsg("Topics MQTT : %s | %s | commandes : %s", topicTele, topicAlert, topicCmd);
  } else if (!strcmp(cmd, "etat")) {
    EventBits_t lvl = xEventGroupGetBits(sysEvents);
    logMsg("Etat %s | temp haute:%d capteur HS:%d wifi:%d mqtt:%d defaut wd:%d",
         STATE_NAMES[sysState], !!(lvl & EV_TEMP_HIGH), !!(lvl & EV_SENSOR_FAIL),
         !!(lvl & EV_WIFI_UP), !!(lvl & EV_MQTT_UP), !!(lvl & EV_HB_FAULT));
  } else if (!strcmp(cmd, "seuil")) {
    if (arg && *arg) {
      float t = atof(arg);
      if (t >= THRESHOLD_MIN && t <= THRESHOLD_MAX) {
        setThreshold(t);
        postMsg(MSG_ALERT, "Seuil = %.1f C (via %s)", t, src);
      } else {
        logMsg("Seuil hors limites (%.0f-%.0f)", THRESHOLD_MIN, THRESHOLD_MAX);
      }
    } else {
      logMsg("Seuil actuel : %.1f C", getThreshold());
    }
  } else if (!strcmp(cmd, "ack")) {
    xEventGroupSetBits(sysEvents, EV_ACK);
  } else if (!strcmp(cmd, "chute")) {
    fallCount++;
    xEventGroupSetBits(sysEvents, EV_FALL);
  } else if (!strcmp(cmd, "bloque")) {
    char *name = arg;
    char *sec = name ? strchr(name, ' ') : NULL;
    if (sec) *sec++ = 0;
    int idx = -1;
    for (int i = 0; name && i < T_COUNT; i++)
      if (!strcasecmp(name, TASK_NAMES[i])) idx = i;
    if (idx < 0 || !sec || atoi(sec) <= 0) {
      logMsg("Usage : bloque <imu|env|superv|alarme|affich|comm> <secondes>");
    } else if (idx == T_CONSOLE) {
      logMsg("Impossible de bloquer la console depuis elle-meme");
    } else {
      blockReqMs[idx] = (uint32_t)atoi(sec) * 1000;
    }
  } else if (!strcmp(cmd, "stats")) {
    printStats();
  } else if (!strcmp(cmd, "reset")) {
    imuMaxExecUs = 0; imuMaxJitterUs = 0; imuMissed = 0;
    logMsg("Statistiques remises a zero");
  } else if (*cmd) {
    logMsg("Commande inconnue : '%s' (tapez 'aide')", cmd);
  }
}

// ============================ Tâche CONSOLE ==========================
void ConsoleTask(void *pv) {
  char line[48];
  size_t len = 0;
  Cmd_t c;

  for (;;) {
    checkBlockRequest(T_CONSOLE);

    while (Serial.available()) {
      char ch = Serial.read();
      if (ch == '\r' || ch == '\n') {
        if (len) { line[len] = 0; handleCommand(line, "serie"); len = 0; }
      } else if (len < sizeof(line) - 1) {
        line[len++] = ch;
      }
    }

    if (xQueueReceive(cmdQueue, &c, pdMS_TO_TICKS(50)) == pdTRUE)
      handleCommand(c.text, "mqtt");

    heartbeat(T_CONSOLE);
  }
}

// ============================ setup ==================================
void setup() {
  Serial.begin(115200);
  delay(200);

  pinMode(PIN_LED, OUTPUT);
  pinMode(PIN_BUZZER, OUTPUT);
  pinMode(PIN_BUTTON, INPUT_PULLUP);

  // Paramètres persistants (NVS)
  prefs.begin("station", false);
  tempThreshold = prefs.getFloat("seuil", 30.0f);
  if (esp_reset_reason() == ESP_RST_SW) {
    prefs.putUInt("wdresets", prefs.getUInt("wdresets", 0) + 1);
    Serial.println("! Redemarrage provoque par le watchdog logiciel");
  }

  // Identifiants MQTT uniques (dérivés de l'adresse MAC)
  uint32_t id = (uint32_t)ESP.getEfuseMac();
  snprintf(clientId,   sizeof(clientId),   "station-%08lx", (unsigned long)id);
  snprintf(topicTele,  sizeof(topicTele),  "isi-station/%08lx/telemetrie", (unsigned long)id);
  snprintf(topicAlert, sizeof(topicAlert), "isi-station/%08lx/alertes", (unsigned long)id);
  snprintf(topicCmd,   sizeof(topicCmd),   "isi-station/%08lx/cmd", (unsigned long)id);

  // Capteurs et écran
  dht.setup(PIN_DHT, DHTesp::DHT22);
  Wire.begin(21, 22);
  Wire.setClock(400000);
  if (!oled.begin(SSD1306_SWITCHCAPVCC, 0x3C)) Serial.println("Erreur OLED");
  oled.clearDisplay();
  oled.display();
  mpuOk = mpu.begin(0x68, &Wire);
  if (mpuOk) {
    mpu.setAccelerometerRange(MPU6050_RANGE_8_G);
    mpu.setFilterBandwidth(MPU6050_BAND_44_HZ);
  } else {
    Serial.println("Erreur MPU6050");
  }

  // Objets FreeRTOS
  sysEvents   = xEventGroupCreate();
  hbGroup     = xEventGroupCreate();
  imuMailbox  = xQueueCreate(1, sizeof(ImuData_t));
  envMailbox  = xQueueCreate(1, sizeof(EnvData_t));
  commQueue   = xQueueCreate(8, sizeof(Msg_t));
  cmdQueue    = xQueueCreate(4, sizeof(Cmd_t));
  i2cMutex    = xSemaphoreCreateMutex();
  serialMutex = xSemaphoreCreateMutex();

  Serial.println();
  Serial.println("=== Station de surveillance temps reel (ESP32 + FreeRTOS) ===");
  Serial.printf("Seuil : %.1f C | Topics : %s, %s, %s\n", tempThreshold, topicTele, topicAlert, topicCmd);
  Serial.println("Tapez 'aide' pour la liste des commandes.");
  Serial.println("temps_ms,temp_C,hum_pct,g,etat,seuil_C");

  // Tâches (piles en octets sur ESP32)
  xTaskCreatePinnedToCore(ImuTask,        "IMU",     4096, NULL, 5, &hTask[T_IMU],     1);
  xTaskCreatePinnedToCore(SupervisorTask, "SUPERV",  3072, NULL, 4, &hTask[T_SUP],     1);
  xTaskCreatePinnedToCore(AlarmTask,      "ALARME",  3072, NULL, 4, &hTask[T_ALARM],   1);
  xTaskCreatePinnedToCore(EnvTask,        "ENV",     4096, NULL, 3, &hTask[T_ENV],     1);
  xTaskCreatePinnedToCore(DisplayTask,    "AFFICH",  4096, NULL, 2, &hTask[T_DISP],    1);
  xTaskCreatePinnedToCore(CommTask,       "COMM",    6144, NULL, 1, &hTask[T_COMM],    0);
  xTaskCreatePinnedToCore(ConsoleTask,    "CONSOLE", 4096, NULL, 1, &hTask[T_CONSOLE], 0);

  // Watchdog de supervision
  wdTimer = xTimerCreate("WD", pdMS_TO_TICKS(WD_PERIOD_MS), pdTRUE, NULL, watchdogCallback);
  xTimerStart(wdTimer, 0);

  attachInterrupt(digitalPinToInterrupt(PIN_BUTTON), onButton, FALLING);
}

void loop() {
  vTaskDelete(NULL);   // tout se passe dans les tâches FreeRTOS
}
