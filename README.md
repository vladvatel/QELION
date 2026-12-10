# QELION — Asistent IA Android

Aplicație Android nativă scrisă în **Kotlin** și **Jetpack Compose (Material 3)**, cu integrare **Firebase AI Logic** (cascadă de modele Google cu *Grounding with Google Search*), **Cloud Firestore** (cu persistență offline și sincronizare pe cont Google via **Credential Manager**), stocare locală **Room** pentru modul fără cont și extragere securizată de text din documente (`PDF`, `TXT`, `DOCX`, `Markdown`).

Dezvoltat de **Vlad Vațel** · `applicationId`: `com.aistudio.qelion.qvxrmk`.

---

## 1. Cerințe de mediu

- **JDK 17+** (ținta bytecode Java 11 este configurată în Gradle)
- **Android SDK** (`compileSdk` 36.1, `targetSdk` 36, `minSdk` 24) cu variabila `ANDROID_SDK_ROOT` setată
- **Gradle** compatibil cu versiunea Android Gradle Plugin din `gradle/libs.versions.toml`
- **Node.js 20+** și **Firebase CLI** (`firebase-tools`) — opțional, pentru rularea testelor regulilor Firestore și deploy

---

## 2. Fișiere externe necesare (neincluse sau sensibile)

Într-o clonă curată a repository-ului pot lipsi fișiere locale/secrete:

| Fișier | Obligatoriu la compilare? | Rol |
| :--- | :--- | :--- |
| `app/google-services.json` | **Nu** (pentru compilare) / **Da** (pentru runtime Firebase & Google Sign-In) | Configurația proiectului Firebase (`default_web_client_id`, API key, `project_id`). Când lipsește, `app/build.gradle.kts` generează un `resValue` gol pentru `default_web_client_id` astfel încât build-ul să compileze; la rulare autentificarea Google afișează mesajul de configurare lipsă. |
| `debug.keystore` (în rădăcina proiectului) | **Da** (pentru build `debug` cu `signingConfigs` actual) | Cheia de semnare `debugConfig` (`storePassword = android`, `keyAlias = androiddebugkey`, `keyPassword = android`). Vezi secțiunea 3 pentru generare/decodare. |
| `my-upload-key.jks` (sau `KEYSTORE_PATH`) | **Da** (doar pentru `release`) | Cheia de semnare release, împreună cu variabilele de mediu `STORE_PASSWORD` și `KEY_PASSWORD`. |
| `.env` | **Nu** (folosește `.env.example` implicit) | Configurări gestionate prin Secrets Gradle Plugin. Nu comite `.env` în Git. |

---

## 3. Configurare Firebase

1. Creează sau selectează proiectul Firebase în [Firebase Console](https://console.firebase.google.com/) și adaugă aplicația Android cu pachetul `com.aistudio.qelion.qvxrmk`.
2. Înregistrează amprentele **SHA-1** și **SHA-256** ale keystore-ului folosit (`debug.keystore` pentru dezvoltare și cheia de upload pentru producție):
   ```bash
   keytool -list -v -keystore debug.keystore -alias androiddebugkey -storepass android -keypass android
   ```
3. Activează următoarele servicii Firebase:
   - **Authentication → Sign-in method → Google** (autentificarea anonimă NU este folosită; accesul Firestore este protejat exclusiv prin Google Sign-In via Jetpack Credential Manager).
   - **Cloud Firestore**: creează baza de date numită declarată în `app/src/main/res/values/firebase_applet_config.xml` (`firestore_database_id`) și în `firebase.json` (`ai-studio-android-qelion-3ac96722-83b2-4e74-97b3-738c16b58e87`), sau actualizează numele bazei de date în ambele fișiere.
   - **Firebase AI Logic**: activează Gemini API (Google AI backend).
   - **App Check**: configurează Play Integrity / reCAPTCHA Enterprise (`recaptcha_site_key` în `firebase_applet_config.xml`) pentru producție și providerul Debug pentru dezvoltare.
4. Descarcă `google-services.json` din Firebase Console și plasează-l în `app/google-services.json`.

### Obținerea `debug.keystore` într-o clonă curată

> **Notă:** În AI Studio, blocul `signingConfigs` din `app/build.gradle.kts` nu poate fi modificat automat (pentru compatibilitatea actualizărilor APK).

- Dacă repository-ul conține `debug.keystore.base64`, decodifică-l în rădăcina proiectului:
  ```bash
  base64 -d debug.keystore.base64 > debug.keystore
  ```
- Altfel, generează local un `debug.keystore` standard:
  ```bash
  keytool -genkeypair -v -keystore debug.keystore -storepass android \
    -alias androiddebugkey -keypass android -keyalg RSA -keysize 2048 -validity 10000 \
    -dname "CN=Android Debug,O=Android,C=US"
  ```
- Opțional, dacă lucrezi exclusiv în afara AI Studio, poți folosi cheia debug implicită a Android SDK modificând local `signingConfig` în `buildTypes.debug` din `app/build.gradle.kts`.

---

## 4. Compilare (Build)

```bash
# Compilare APK debug (cu gradle instalat în sistem; local poți folosi și ./gradlew)
gradle :app:assembleDebug

# Compilare APK / AAB release (necesită keystore și variabilele de mediu setate)
export KEYSTORE_PATH=/cale/catre/my-upload-key.jks
export STORE_PASSWORD=...
export KEY_PASSWORD=...
gradle :app:assembleRelease
# sau
gradle :app:bundleRelease
```

---

## 5. Teste automate

### Teste unitare JVM (nu necesită emulator Android sau internet)
```bash
gradle :app:testDebugUnitTest \
  --tests com.example.ContextAndMarkdownTest \
  --tests com.example.QelionReliabilityAndSecurityTest \
  --tests com.example.ExampleUnitTest
```

### Toate testele unitare (inclusiv Robolectric — necesită descărcarea JAR-urilor Android SDK la prima rulare)
```bash
gradle :app:testDebugUnitTest
```

### Teste pentru regulile de securitate Firestore (`firestore.test.js`)
```bash
npm install

# Varianta 1: pornește automat emulatorul Firestore și rulează suita
npm run test:emulator

# Varianta 2: cu un emulator Firestore deja pornit pe 127.0.0.1:8085
FIRESTORE_EMULATOR_HOST=127.0.0.1:8085 npm test
```

---

## 6. Deploy reguli și indexuri Firestore

Asigură-te că ești autentificat în Firebase CLI (`firebase login`) și că proiectul corect este selectat (`firebase use <PROJECT_ID>`), apoi rulează:

```bash
firebase deploy --only firestore
```

Configurația din `firebase.json` mapează atât `firestore.rules`, cât și `firestore.indexes.json` direct pe baza de date numită a aplicației (`ai-studio-android-qelion-3ac96722-83b2-4e74-97b3-738c16b58e87`).

### Diferența dintre `firestore:rules` și `firestore`

- **`firebase deploy --only firestore:rules`** publică **exclusiv** regulile de securitate (`firestore.rules`) și **omite** indexurile declarate în `firestore.indexes.json`. Fără indexul single-field `COLLECTION_GROUP` (`ASCENDING`) pe `messages.userId`, interogările `collectionGroup("messages").whereEqualTo("userId", uid)` folosite la ștergerea completă a datelor din cloud și la reconcilierea mesajelor orfane eșuează în producție cu `FAILED_PRECONDITION`.
- **`firebase deploy --only firestore`** publică **configurația Firestore completă** declarată în `firebase.json` — atât regulile de securitate (`firestore.rules`), cât și indexurile (`firestore.indexes.json`, unde nu sunt necesare indexuri compuse pentru interogările actuale, ci doar `fieldOverride`-ul `COLLECTION_GROUP` pe `messages.userId`). Este comanda recomandată pentru a menține regulile și indexurile sincronizate.

---

## 7. Backend gratuit Cloudflare Workers Free (Nivelul de raționament Mediu — Qwen)

Directorul `backend-worker/` conține Worker-ul Cloudflare **100% gratuit** (planul **Workers Free**, fără card bancar și fără facturare automată) care deservește exclusiv nivelul de raționament **Mediu** pentru utilizatorii autentificați cu Google:
1. **Groq** — `qwen/qwen3.8-27b`
2. **OpenRouter** — `qwen/qwen3.8-27b:free`
3. **Cloudflare Workers AI** — `@cf/qwen/qwen2.5-coder-32b-instruct` (prin bindingul nativ `[ai] binding = "AI"`, fără token extern)

> **Securitate:** Cheile `GROQ_API_KEY` și `OPENROUTER_API_KEY` NU trebuie adăugate în `app/build.gradle.kts`, `.env.example`, `BuildConfig` sau în APK/AAB. Ele stau exclusiv ca secrete Cloudflare server-side.

### Teste automate pentru Worker (Node.js 20+, fără internet sau credențiale)
```bash
node --test backend-worker/test/worker.test.mjs
```

### Deploy în Cloudflare Workers Free
```bash
cd backend-worker
npx wrangler login
npx wrangler secret put GROQ_API_KEY
npx wrangler secret put OPENROUTER_API_KEY
npx wrangler deploy
```
După deploy, copiază URL-ul HTTPS al Worker-ului (de forma `https://qelion-qwen-backend.<subdomen>.workers.dev`) în resursa `qelion_qwen_backend_url` din `app/src/main/res/values/strings.xml` și recompilează aplicația Android.


