# ScreenPulse Live — Build, Architecture & Play Store Guide

## 1. Architecture Overview
ScreenPulse Live is organized into clean, decoupled layers:
- **`data/local`**: Room database (`ScreenPulseDatabase`, `SessionDao`, `SessionEntity`, `TranscriptEntity`) for offline session & transcript persistence, plus `PreferencesManager` (DataStore) for model selection, frame rate, JPEG quality, privacy toggle, voice settings, and theme.
- **`data/live`**:
  - `AiRepository` — Single interface for live screen-aware bidirectional AI sessions.
  - `PlaceholderLiveSessionRepository` — Active placeholder implementation (since Firebase setup was declined) returning clearly labeled sample responses with streaming token chunks and frame-awareness diagnostics.
  - `VoiceOutputEngine` — Android `TextToSpeech` engine with voice output toggle, mute/unmute, adjustable speech rate, live speaking state, and instant barge-in interruption.
  - `LiveSessionManager` — Stateful session orchestrator handling connect/disconnect, reconnect with exponential backoff, session resumption tokens, target model (`gemini-4-live`) and fallback (`gemini-3.8-live`), barge-in interruption, and frame upload telemetry.
- **`service`**:
  - `ScreenCaptureService` — Foreground service (`mediaProjection|dataSync`) managing `MediaProjection`, `VirtualDisplay`, `ImageReader`, throttled frame capture (default 1 FPS), Bitmap resizing & JPEG compression, pause/resume, privacy pause, and ongoing notification controls.
  - `OverlayBubbleService` — Floating draggable corner bubble (`SYSTEM_ALERT_WINDOW`) with spring snap-to-edge behavior, expandable compact chat sheet, latest reply preview, text send, voice stop/mute, and long-press/close full teardown.
- **`ui`**: Jetpack Compose + Material 3 screens (`LiveStudioScreen`, `HistoryScreen`, `SettingsGuideScreen`) with edge-to-edge layout and responsive window width constraints.

## 2. Firebase AI Logic & App Check Notes (Optional Upgrade)
Gemini Live API calls in AI Studio Android builds require **Firebase AI Logic** and **App Check** (no client-side API keys). Because Firebase setup was declined during initial creation:
- No `google-services.json` is required to build or run the app.
- No API keys are hardcoded or embedded anywhere in the APK.
- All AI replies are clearly labeled as placeholder responses.

When you later enable Firebase AI Logic:
1. Enable Firebase AI Logic + App Check in your project and place `google-services.json` in `app/`.
2. Uncomment the Firebase BoM / AI Logic / App Check lines in `app/build.gradle.kts`.
3. Configure `DebugAppCheckProviderFactory` (persisting `FIREBASE_APPCHECK_DEBUG_TOKEN` synchronously with `.commit()`) for debug builds and `RecaptchaAppCheckProviderFactory` for release builds.
4. Implement a `FirebaseLiveSessionRepository` conforming to `AiRepository` targeting `gemini-4-live` with fallback to `gemini-3.8-live`.

## 3. GitHub Actions Mobile APK Builds
`.github/workflows/build-apk.yml` is fully resilient:
- Triggers on `push` to `main` and manual `workflow_dispatch`.
- Sets up JDK 17 (Temurin) on `ubuntu-latest`.
- Guards `google-services.json` so builds never fail when Firebase is omitted.
- Automatically generates a temporary `debug.keystore` via `keytool` if missing.
- Falls back to `gradle/actions/setup-gradle@v4` if `gradlew` is absent.
- Uploads `app-debug-apk` from `**/build/outputs/apk/debug/*.apk`.

## 4. Android 14 / 15+ Foreground Service Rules
- **Explicit types**: `ScreenCaptureService` declares `android:foregroundServiceType="mediaProjection|dataSync"` along with `FOREGROUND_SERVICE_MEDIA_PROJECTION` and `FOREGROUND_SERVICE_DATA_SYNC`.
- **Android 14+ MediaProjection consent**: Each capture session requires a fresh `MediaProjectionManager.createScreenCaptureIntent()` token, and `startForeground(...)` MUST be called **before** `getMediaProjection()`.
- **Mandatory Callback**: Register `MediaProjection.Callback` before calling `createVirtualDisplay()` and cleanly tear down on `onStop()`.
- **Android 15+ `dataSync` limits**: The OS enforces a 6-hour rolling quota on `dataSync` foreground services within 24 hours; handle `Service.onTimeout(int, int)` cleanly and stop capture gracefully.
- **Notifications**: Request `POST_NOTIFICATIONS` at runtime on Android 13+ so users can always see and control active screen sharing.

## 5. Google Play Review Caveats (`SYSTEM_ALERT_WINDOW` + `MediaProjection`)
- **Prominent Disclosure**: Explain clearly *why* screen capture and overlay permission are needed before redirecting to system settings or launching `MediaProjection` consent.
- **User-Initiated Only**: Never start capture automatically in the background or on boot. Always show a persistent indicator and one-tap Pause/Privacy/Stop controls.
- **Overlay Integrity**: `SYSTEM_ALERT_WINDOW` must not obscure system permission dialogs, lock screens, or imitate OS notifications. Automatically minimize or pause when sensitive screens are open.
- **Least Privilege**: Avoid broad storage permissions (`READ_MEDIA_IMAGES`) and omit `RECORD_AUDIO` if the flow is text-in, voice-out.
- **Privacy Policy & Data Safety**: Clearly document whether captured frames are processed ephemerally in-memory and never stored or shared persistently without consent.
