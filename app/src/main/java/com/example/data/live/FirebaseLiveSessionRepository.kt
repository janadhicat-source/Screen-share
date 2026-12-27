package com.example.data.live

import android.graphics.Bitmap
import android.graphics.BitmapFactory
import android.util.Log
import com.example.data.model.FrameTelemetry
import com.example.data.model.LiveModelOption
import com.google.firebase.Firebase
import com.google.firebase.FirebaseApp
import com.google.firebase.ai.GenerativeModel
import com.google.firebase.ai.ai
import com.google.firebase.ai.type.Content
import com.google.firebase.ai.type.QuotaExceededException
import com.google.firebase.ai.type.RequestTimeoutException
import com.google.firebase.ai.type.ServerException
import com.google.firebase.ai.type.ThinkingLevel
import com.google.firebase.ai.type.content
import com.google.firebase.ai.type.generationConfig
import com.google.firebase.ai.type.thinkingConfig
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.withTimeout
import java.util.UUID
import java.util.concurrent.atomic.AtomicReference

/**
 * Real multimodal Gemini implementation backed by Firebase AI Logic + App Check.
 *
 * Features:
 * - Inspects the latest compressed MediaProjection JPEG frame alongside the user's question.
 * - Maintains short multi-turn conversation history so follow-up questions feel natural.
 * - Uses explicit ThinkingLevel (LOW for gemini-4-hydrogen / gemini-3.8-flash, MINIMAL for gemini-3.5-flash-lite).
 * - Streams chunks for low time-to-first-token and clean barge-in cancellation.
 * - Splits timeout budgets (25s primary -> 35s fallback) and fails over ONLY on transient errors.
 */
class FirebaseLiveSessionRepository : AiRepository {

    override val isPlaceholderBackend: Boolean = false

    private val latestFrameBytes = AtomicReference<ByteArray?>(null)
    private val conversationHistory = mutableListOf<Content>()
    private val historyLock = Any()

    @Volatile
    private var interruptedFlag = false

    private val sharedSystemInstruction by lazy {
        content {
            text(
                """
                You are ScreenPulse Live, a sharp, natural, screen-aware voice assistant on Android.
                When a screenshot of the user's screen is attached, carefully inspect all visible text, buttons, errors, code, charts, apps, and layouts and answer the user's question directly and accurately.
                Write in clear, concise, natural conversational sentences suitable for reading aloud—avoid raw markdown symbols, asterisks, hashtags, or repetitive filler preambles.
                Keep answers focused (usually 1–4 short sentences unless the user asks for detailed steps).
                If no screen image is attached or Privacy Shield is active, briefly mention that you cannot see the screen right now and still give the most helpful answer possible.
                """.trimIndent()
            )
        }
    }

    private val hydrogenModel by lazy {
        createModel(
            modelName = LiveModelOption.GEMINI_4_HYDROGEN.id,
            level = ThinkingLevel.LOW
        )
    }

    private val flashModel by lazy {
        createModel(
            modelName = LiveModelOption.GEMINI_3_8_FLASH.id,
            level = ThinkingLevel.LOW
        )
    }

    private val fallbackLiteModel by lazy {
        createModel(
            modelName = LiveModelOption.GEMINI_3_5_FLASH_LITE.id,
            level = ThinkingLevel.MINIMAL
        )
    }

    private fun createModel(modelName: String, level: ThinkingLevel): GenerativeModel =
        Firebase.ai.generativeModel(
            modelName = modelName,
            generationConfig = generationConfig {
                temperature = 0.65f
                maxOutputTokens = 1024
                thinkingConfig = thinkingConfig {
                    thinkingLevel = level
                }
            },
            systemInstruction = sharedSystemInstruction
        )

    private fun modelFor(option: LiveModelOption): GenerativeModel = when (option) {
        LiveModelOption.GEMINI_4_HYDROGEN -> hydrogenModel
        LiveModelOption.GEMINI_3_8_FLASH -> flashModel
        LiveModelOption.GEMINI_3_5_FLASH_LITE -> fallbackLiteModel
    }

    override suspend fun connect(
        model: LiveModelOption,
        resumeToken: String?
    ): Result<String> {
        val token = if (!resumeToken.isNullOrBlank()) {
            resumeToken
        } else {
            "live_${UUID.randomUUID().toString().take(8)}"
        }
        return Result.success(token)
    }

    override fun streamTurn(
        prompt: String,
        model: LiveModelOption,
        frameTelemetry: FrameTelemetry,
        hasRecentFrame: Boolean,
        privacyShieldActive: Boolean,
        includeTranscript: Boolean
    ): Flow<LiveResponseEvent> = flow {
        interruptedFlag = false

        val isFirebaseReady = runCatching { FirebaseApp.getInstance() }.isSuccess
        if (!isFirebaseReady) {
            emit(
                LiveResponseEvent.Error(
                    message = "Firebase is not initialized in this APK. Ensure app/google-services.json is included when building.",
                    isTransient = false
                )
            )
            return@flow
        }

        val frameBytes = if (!privacyShieldActive && hasRecentFrame) {
            latestFrameBytes.get()
        } else {
            null
        }

        val decodedBitmap: Bitmap? = frameBytes?.let { bytes ->
            runCatching { BitmapFactory.decodeByteArray(bytes, 0, bytes.size) }
                .onFailure { Log.w(TAG, "Failed decoding latest screen JPEG", it) }
                .getOrNull()
        }

        val userTurnContent = content("user") {
            if (decodedBitmap != null) {
                image(decodedBitmap)
                text(prompt)
            } else {
                val contextHint = if (privacyShieldActive) {
                    "(Privacy Shield is ON — no screen image attached.) "
                } else {
                    "(No screen frame is currently shared.) "
                }
                text("$contextHint$prompt")
            }
        }

        val historySnapshot = synchronized(historyLock) {
            conversationHistory.toList()
        }

        val primary = modelFor(model)
        val useFallback = model != LiveModelOption.GEMINI_3_5_FLASH_LITE
        val fallback = fallbackLiteModel

        try {
            var activeModelUsed = model.id
            val fullText = try {
                withTimeout(PRIMARY_TIMEOUT_MS) {
                    collectStream(
                        target = primary,
                        history = historySnapshot,
                        userTurn = userTurnContent,
                        emitChunk = { delta -> emit(LiveResponseEvent.TextChunk(delta)) }
                    )
                }
            } catch (e: TimeoutCancellationException) {
                currentCoroutineContext().ensureActive()
                if (!useFallback) throw e
                Log.w(TAG, "Primary model ${model.id} timed out; falling back to gemini-3.5-flash-lite", e)
                activeModelUsed = LiveModelOption.GEMINI_3_5_FLASH_LITE.id
                withTimeout(FALLBACK_TIMEOUT_MS) {
                    collectStream(
                        target = fallback,
                        history = historySnapshot,
                        userTurn = userTurnContent,
                        emitChunk = { delta -> emit(LiveResponseEvent.TextChunk(delta)) }
                    )
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                if (!useFallback || !isTransientAiFailure(e)) {
                    throw e
                }
                Log.w(TAG, "Primary model ${model.id} hit transient error; falling back to gemini-3.5-flash-lite", e)
                activeModelUsed = LiveModelOption.GEMINI_3_5_FLASH_LITE.id
                withTimeout(FALLBACK_TIMEOUT_MS) {
                    collectStream(
                        target = fallback,
                        history = historySnapshot,
                        userTurn = userTurnContent,
                        emitChunk = { delta -> emit(LiveResponseEvent.TextChunk(delta)) }
                    )
                }
            }

            if (interruptedFlag) return@flow

            if (fullText.isNotBlank()) {
                synchronized(historyLock) {
                    // Store lightweight text-only history so we don't keep old screenshots in RAM.
                    conversationHistory.add(content("user") { text(prompt) })
                    conversationHistory.add(content("model") { text(fullText) })
                    while (conversationHistory.size > MAX_HISTORY_ENTRIES) {
                        conversationHistory.removeAt(0)
                    }
                }
                emit(
                    LiveResponseEvent.Completed(
                        fullText = fullText,
                        modelId = activeModelUsed,
                        isPlaceholder = false
                    )
                )
            } else {
                emit(
                    LiveResponseEvent.Error(
                        message = "Gemini returned an empty response. Please try again.",
                        isTransient = false
                    )
                )
            }
        } catch (e: TimeoutCancellationException) {
            Log.e(TAG, "Gemini request timed out after fallback attempt", e)
            emit(
                LiveResponseEvent.Error(
                    message = "Request timed out. Check your connection and try again.",
                    isTransient = true
                )
            )
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            Log.e(TAG, "Firebase AI generation failed", e)
            val msg = e.localizedMessage?.takeIf { it.isNotBlank() }
                ?: "Gemini request failed. Check App Check & network connection."
            emit(
                LiveResponseEvent.Error(
                    message = msg,
                    isTransient = isTransientAiFailure(e)
                )
            )
        } finally {
            decodedBitmap?.recycle()
        }
    }

    private suspend fun collectStream(
        target: GenerativeModel,
        history: List<Content>,
        userTurn: Content,
        emitChunk: suspend (String) -> Unit
    ): String {
        val chat = target.startChat(history = history)
        val accumulated = StringBuilder()
        chat.sendMessageStream(userTurn).collect { chunk ->
            if (interruptedFlag) return@collect
            val delta = chunk.text
            if (!delta.isNullOrEmpty()) {
                accumulated.append(delta)
                emitChunk(delta)
            }
        }
        return accumulated.toString().trim()
    }

    override suspend fun onScreenFrame(
        jpegBytes: ByteArray,
        width: Int,
        height: Int
    ) {
        latestFrameBytes.set(jpegBytes)
    }

    override suspend fun interrupt() {
        interruptedFlag = true
    }

    override suspend fun disconnect() {
        interruptedFlag = true
        latestFrameBytes.set(null)
        synchronized(historyLock) {
            conversationHistory.clear()
        }
    }

    private fun isTransientAiFailure(e: Exception): Boolean {
        if (e is RequestTimeoutException || e is QuotaExceededException) {
            return true
        }
        if (e is ServerException) {
            val message = e.message.orEmpty().lowercase()
            if ("app check" in message || NON_TRANSIENT_HTTP_STATUS_REGEX.containsMatchIn(message)) {
                return false
            }
            return TRANSIENT_HTTP_STATUS_REGEX.containsMatchIn(message) ||
                TRANSIENT_SERVER_ERROR_PHRASES.any { phrase -> phrase in message }
        }
        return false
    }

    companion object {
        private const val TAG = "FirebaseLiveRepo"
        private const val PRIMARY_TIMEOUT_MS = 25_000L
        private const val FALLBACK_TIMEOUT_MS = 35_000L
        private const val MAX_HISTORY_ENTRIES = 12

        private val TRANSIENT_HTTP_STATUS_REGEX = Regex("\\b(?:429|503|504)\\b")
        private val NON_TRANSIENT_HTTP_STATUS_REGEX = Regex("\\b(?:400|401|403)\\b")
        private val TRANSIENT_SERVER_ERROR_PHRASES = listOf(
            "unavailable",
            "overloaded",
            "high demand",
            "resource exhausted",
            "resource_exhausted",
            "quota",
            "rate limit",
            "too many requests",
            "deadline exceeded"
        )
    }
}
