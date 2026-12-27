package com.example.data.model

enum class LiveModelOption(
    val id: String,
    val displayName: String,
    val badge: String,
    val description: String
) {
    GEMINI_4_HYDROGEN(
        id = "gemini-4-hydrogen",
        displayName = "Gemini 4 Hydrogen",
        badge = "PRIMARY",
        description = "Fast flagship multimodal model with sharp screen understanding and low thinking."
    ),
    GEMINI_3_8_FLASH(
        id = "gemini-3.8-flash",
        displayName = "Gemini 3.8 Flash",
        badge = "BALANCED",
        description = "Balanced multimodal reasoning alternative with low thinking latency."
    ),
    GEMINI_3_5_FLASH_LITE(
        id = "gemini-3.5-flash-lite",
        displayName = "Gemini 3.5 Flash-Lite",
        badge = "FALLBACK",
        description = "Ultra-fast automatic fallback for high-demand or timeout recovery."
    );

    companion object {
        fun fromId(id: String): LiveModelOption = when (id) {
            "gemini-4-live" -> GEMINI_4_HYDROGEN
            "gemini-3.8-live" -> GEMINI_3_5_FLASH_LITE
            else -> entries.firstOrNull { it.id == id } ?: GEMINI_4_HYDROGEN
        }
    }
}

enum class SessionConnectionState(val label: String) {
    DISCONNECTED("Standby"),
    CONNECTING("Connecting…"),
    CONNECTED("Connected"),
    RECONNECTING("Reconnecting…"),
    ERROR("Attention")
}

enum class CaptureStatus(val label: String) {
    OFF("Off"),
    CAPTURING("Sharing"),
    PAUSED("Paused"),
    PRIVACY_SHIELD("Privacy Shield")
}

enum class MessageRole {
    USER,
    ASSISTANT,
    SYSTEM
}

enum class ThemeMode(val label: String) {
    DARK("Obsidian"),
    LIGHT("Daylight"),
    SYSTEM("System")
}

data class FrameTelemetry(
    val captureStatus: CaptureStatus = CaptureStatus.OFF,
    val framesSent: Int = 0,
    val lastFrameBytes: Int = 0,
    val lastFrameWidth: Int = 0,
    val lastFrameHeight: Int = 0,
    val lastFrameTimestampMs: Long = 0L,
    val actualFps: Float = 0f,
    val totalBytesSent: Long = 0L
) {
    val lastFrameKb: String
        get() = if (lastFrameBytes > 0) "${(lastFrameBytes / 1024f).let { String.format("%.1f", it) }} KB" else "—"

    val totalMb: String
        get() = String.format("%.2f MB", totalBytesSent / (1024f * 1024f))
}

data class AppSettings(
    val primaryModel: LiveModelOption = LiveModelOption.GEMINI_4_HYDROGEN,
    val fallbackModel: LiveModelOption = LiveModelOption.GEMINI_3_5_FLASH_LITE,
    val frameRateFps: Float = 1.0f,
    val jpegQuality: Int = 62,
    val maxFrameWidth: Int = 720,
    val voiceOutputEnabled: Boolean = true,
    val isMuted: Boolean = false,
    val speechRate: Float = 1.05f,
    val privacyShieldActive: Boolean = false,
    val autoBubbleOnLeave: Boolean = true,
    val includeTranscripts: Boolean = true,
    val themeMode: ThemeMode = ThemeMode.DARK
)

data class ChatMessage(
    val id: Long = 0L,
    val sessionId: Long = 0L,
    val role: MessageRole,
    val content: String,
    val timestampMs: Long = System.currentTimeMillis(),
    val modelId: String = LiveModelOption.GEMINI_4_HYDROGEN.id,
    val isPlaceholder: Boolean = false,
    val wasInterrupted: Boolean = false,
    val frameCountAtTurn: Int = 0
)

data class SessionSummary(
    val id: Long,
    val title: String,
    val modelId: String,
    val startedAtMs: Long,
    val endedAtMs: Long?,
    val messageCount: Int,
    val framesProcessed: Int,
    val resumeToken: String
)

data class LiveSessionSnapshot(
    val activeSessionId: Long? = null,
    val connectionState: SessionConnectionState = SessionConnectionState.DISCONNECTED,
    val activeModel: LiveModelOption = LiveModelOption.GEMINI_4_HYDROGEN,
    val isUsingFallback: Boolean = false,
    val isGenerating: Boolean = false,
    val isSpeaking: Boolean = false,
    val resumeToken: String = "",
    val reconnectAttempts: Int = 0,
    val streamingDraft: String = "",
    val lastAssistantReply: String = "",
    val statusNotice: String? = null,
    val isPlaceholderBackend: Boolean = false,
    val overlayActive: Boolean = false,
    val frameTelemetry: FrameTelemetry = FrameTelemetry(),
    val messages: List<ChatMessage> = emptyList()
)
