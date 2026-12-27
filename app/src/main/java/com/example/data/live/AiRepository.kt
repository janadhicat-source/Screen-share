package com.example.data.live

import com.example.data.model.FrameTelemetry
import com.example.data.model.LiveModelOption
import kotlinx.coroutines.flow.Flow

sealed interface LiveResponseEvent {
    data class TextChunk(val delta: String) : LiveResponseEvent
    data class Completed(
        val fullText: String,
        val modelId: String,
        val isPlaceholder: Boolean
    ) : LiveResponseEvent
    data class Error(val message: String, val isTransient: Boolean) : LiveResponseEvent
}

/**
 * Single abstraction for ScreenPulse Live bidirectional sessions.
 *
 * When Firebase AI Logic is enabled in the project, swap the binding in AppContainer
 * with a FirebaseLiveSessionRepository backed by Firebase AI Logic + App Check
 * (targeting `gemini-4-live` with fallback to `gemini-3.8-live`).
 */
interface AiRepository {
    val isPlaceholderBackend: Boolean

    suspend fun connect(
        model: LiveModelOption,
        resumeToken: String?
    ): Result<String>

    fun streamTurn(
        prompt: String,
        model: LiveModelOption,
        frameTelemetry: FrameTelemetry,
        hasRecentFrame: Boolean,
        privacyShieldActive: Boolean,
        includeTranscript: Boolean
    ): Flow<LiveResponseEvent>

    suspend fun onScreenFrame(
        jpegBytes: ByteArray,
        width: Int,
        height: Int
    )

    suspend fun interrupt()

    suspend fun disconnect()
}
