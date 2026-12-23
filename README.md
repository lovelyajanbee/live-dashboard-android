# Live Dashboard · Android (Standalone / Zero Hosting)

Offline-first, serverless Android app version of **Live F&O Dashboard**. No Flask server, no Vercel, no Pella, no hosting required:
- **Direct Upstox API calls** (`https://api.upstox.com` & `https://api-sandbox.upstox.com`) natively in Kotlin (`UpstoxClient.kt` + `OkHttp` + `GZIPInputStream` streaming `NSE.json.gz`).
- **Local On-Device SQLite Storage** (`MarketDb.kt` storing 5m/1d candles, EOD summaries, Upstox tokens, prefs, and Sandbox Option orders locally on Android).
- **Local Kotlin Analysis Engine** (`AnalysisEngine.kt` running 15m OR breakout/discard, CB/PD/15m checks, `9:30+`, positive-only Score, Top 5 & Top 10 leaders, History Replay).
- **WebView UI** (`assets/www/` via `WebViewAssetLoader` + async `AndroidBridge` intercepting `/api/*` locally inside the app).

## Build & Run

1. Open `/Users/kamal/Live-dashboard-android` in **Android Studio** (JDK 17, Android SDK 35) and run on an Android device/emulator.
2. Or push to GitHub — [build-apk.yml](.github/workflows/build-apk.yml) automatically builds `app-debug.apk` as a downloadable GitHub Actions artifact.

## In-App Setup

1. Open **⚙ Setup → Upstox API**, paste your Upstox Access / Analytics Token, and tap **Test & Save** (or use Demo / Mock Mode offline).
2. Open **⚙ Setup → Sandbox Options API** to save your Upstox Sandbox Token locally on device for Stock Option orders (`Next 2 Expiries` + `Order History`).
