package com.example.data.live

import com.example.data.model.FrameTelemetry
import com.example.data.model.LiveModelOption
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import java.util.UUID

/**
 * Placeholder implementation active while Firebase setup is declined.
 * Clearly labels every generated response as a sample placeholder and never embeds
 * API keys or performs direct Gemini REST requests.
 */
class PlaceholderLiveSessionRepository : AiRepository {

    override val isPlaceholderBackend: Boolean = true

    @Volatile
    private var lastFrameBytesLength: Int = 0

    @Volatile
    private var lastFrameResolution: String = ""

    @Volatile
    private var interruptedFlag: Boolean = false

    override suspend fun connect(
        model: LiveModelOption,
        resumeToken: String?
    ): Result<String> {
        delay(450L)
        val token = if (!resumeToken.isNullOrBlank()) {
            resumeToken
        } else {
            "res_${UUID.randomUUID().toString().take(8)}"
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
        val reply = buildPlaceholderReply(
            prompt = prompt,
            model = model,
            frameTelemetry = frameTelemetry,
            hasRecentFrame = hasRecentFrame,
            privacyShieldActive = privacyShieldActive,
            includeTranscript = includeTranscript
        )

        val words = reply.split(" ")
        val accumulated = StringBuilder()

        // Slight prefill pause to emulate live TTFT.
        delay(220L)

        for ((index, word) in words.withIndex()) {
            if (interruptedFlag) break
            val token = if (index == 0) word else " $word"
            accumulated.append(token)
            emit(LiveResponseEvent.TextChunk(token))
            delay(48L)
        }

        if (!interruptedFlag) {
            emit(
                LiveResponseEvent.Completed(
                    fullText = accumulated.toString(),
                    modelId = model.id,
                    isPlaceholder = true
                )
            )
        }
    }

    override suspend fun onScreenFrame(
        jpegBytes: ByteArray,
        width: Int,
        height: Int
    ) {
        lastFrameBytesLength = jpegBytes.size
        lastFrameResolution = "${width}x${height}"
    }

    override suspend fun interrupt() {
        interruptedFlag = true
    }

    override suspend fun disconnect() {
        interruptedFlag = true
        lastFrameBytesLength = 0
        lastFrameResolution = ""
    }

    private fun buildPlaceholderReply(
        prompt: String,
        model: LiveModelOption,
        frameTelemetry: FrameTelemetry,
        hasRecentFrame: Boolean,
        privacyShieldActive: Boolean,
        includeTranscript: Boolean
    ): String {
        val frameNote = when {
            privacyShieldActive ->
                "Privacy Shield is active, so screen frames are currently withheld."
            hasRecentFrame && lastFrameBytesLength > 0 ->
                "Latest compressed frame received (${lastFrameResolution.ifBlank { "${frameTelemetry.lastFrameWidth}x${frameTelemetry.lastFrameHeight}" }}, ${String.format("%.1f", lastFrameBytesLength / 1024f)} KB JPEG, ${frameTelemetry.framesSent} total frames)."
            frameTelemetry.framesSent > 0 ->
                "Tracking ${frameTelemetry.framesSent} shared screen frames (${frameTelemetry.lastFrameKb} last frame)."
            else ->
                "No screen frames are streaming yet. Tap Share Screen to attach live context."
        }

        val normalized = prompt.lowercase()
        val body = when {
            "summarize" in normalized || "summary" in normalized || "on my screen" in normalized ->
                "Placeholder response — Enable Firebase AI Logic to inspect real screen pixels with ${model.id}. $frameNote"
            "explain" in normalized || "what" in normalized || "how" in normalized ->
                "Placeholder response — Once connected to Firebase AI Logic (${model.id}), ScreenPulse Live will answer \"$prompt\" using your active display context. $frameNote"
            "step" in normalized || "guide" in normalized || "next" in normalized ->
                "Placeholder response — Step-by-step live walkthroughs activate after enabling Firebase AI Logic (${model.id}). $frameNote"
            "translate" in normalized ->
                "Placeholder response — Live on-screen translation is ready for ${model.id} once Firebase AI Logic is connected. $frameNote"
            else ->
                "Placeholder response (${model.id}) — Received \"$prompt\". Enable Firebase AI Logic + App Check for live Gemini multimodal reasoning. $frameNote"
        }

        return if (includeTranscript) body else "[Voice-only mode] $body"
    }
}
