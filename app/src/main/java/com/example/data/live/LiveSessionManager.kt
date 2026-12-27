package com.example.data.live

import com.example.data.local.PreferencesManager
import com.example.data.local.SessionRepository
import com.example.data.model.AppSettings
import com.example.data.model.CaptureStatus
import com.example.data.model.ChatMessage
import com.example.data.model.FrameTelemetry
import com.example.data.model.LiveModelOption
import com.example.data.model.LiveSessionSnapshot
import com.example.data.model.MessageRole
import com.example.data.model.SessionConnectionState
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch

/**
 * Stateful orchestrator for the live assistant session, bridging:
 * - AiRepository (placeholder until Firebase AI Logic is enabled)
 * - VoiceOutputEngine (TextToSpeech with instant barge-in)
 * - SessionRepository (offline Room persistence)
 * - ScreenCaptureService frame telemetry & JPEG buffers
 * - OverlayBubbleService compact floating controls
 */
class LiveSessionManager(
    private val aiRepository: AiRepository,
    private val voiceEngine: VoiceOutputEngine,
    private val sessionRepository: SessionRepository,
    private val preferencesManager: PreferencesManager
) {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Main.immediate)

    private val _snapshot = MutableStateFlow(
        LiveSessionSnapshot(isPlaceholderBackend = aiRepository.isPlaceholderBackend)
    )
    val snapshot: StateFlow<LiveSessionSnapshot> = _snapshot.asStateFlow()

    private val _settings = MutableStateFlow(AppSettings())
    val settings: StateFlow<AppSettings> = _settings.asStateFlow()

    private var activeTurnJob: Job? = null
    private var messageObserverJob: Job? = null
    private var reconnectJob: Job? = null
    private val recentFrameTimestamps = ArrayDeque<Long>()

    init {
        scope.launch {
            preferencesManager.settingsFlow.collect { updated ->
                _settings.value = updated
                voiceEngine.setSpeechRate(updated.speechRate)
                if (!updated.voiceOutputEnabled || updated.isMuted) {
                    voiceEngine.stop()
                }
                _snapshot.update { current ->
                    val captureStatus = when {
                        current.frameTelemetry.captureStatus == CaptureStatus.OFF -> CaptureStatus.OFF
                        updated.privacyShieldActive -> CaptureStatus.PRIVACY_SHIELD
                        current.frameTelemetry.captureStatus == CaptureStatus.PAUSED -> CaptureStatus.PAUSED
                        else -> CaptureStatus.CAPTURING
                    }
                    current.copy(
                        activeModel = if (current.isUsingFallback) updated.fallbackModel else updated.primaryModel,
                        frameTelemetry = current.frameTelemetry.copy(captureStatus = captureStatus)
                    )
                }
            }
        }

        scope.launch {
            voiceEngine.isSpeaking.collect { speaking ->
                _snapshot.update { it.copy(isSpeaking = speaking) }
            }
        }
    }

    suspend fun ensureConnected(useFallback: Boolean = false): Long {
        val current = _snapshot.value
        val existingId = current.activeSessionId
        if (existingId != null && current.connectionState == SessionConnectionState.CONNECTED && !useFallback) {
            return existingId
        }

        val prefs = preferencesManager.settingsFlow.first()
        val targetModel = if (useFallback) prefs.fallbackModel else prefs.primaryModel
        val tokenToResume = current.resumeToken.ifBlank { null }

        _snapshot.update {
            it.copy(
                connectionState = if (tokenToResume != null) {
                    SessionConnectionState.RECONNECTING
                } else {
                    SessionConnectionState.CONNECTING
                },
                activeModel = targetModel,
                isUsingFallback = useFallback,
                statusNotice = null
            )
        }

        val result = aiRepository.connect(targetModel, tokenToResume)
        val resumeToken = result.getOrElse { err ->
            if (!useFallback && prefs.fallbackModel != prefs.primaryModel) {
                return ensureConnected(useFallback = true)
            }
            _snapshot.update {
                it.copy(
                    connectionState = SessionConnectionState.ERROR,
                    statusNotice = err.message ?: "Unable to connect live session."
                )
            }
            throw err
        }

        val sessionId = existingId ?: sessionRepository.createSession(
            title = "Live Session",
            modelId = targetModel.id,
            resumeToken = resumeToken
        )

        if (existingId != null) {
            sessionRepository.updateModel(existingId, targetModel.id)
        }

        observeSessionMessages(sessionId)

        _snapshot.update {
            it.copy(
                activeSessionId = sessionId,
                connectionState = SessionConnectionState.CONNECTED,
                activeModel = targetModel,
                isUsingFallback = useFallback,
                resumeToken = resumeToken,
                reconnectAttempts = 0,
                statusNotice = if (useFallback) {
                    "Switched to fallback ${targetModel.id}"
                } else {
                    null
                }
            )
        }
        return sessionId
    }

    private fun observeSessionMessages(sessionId: Long) {
        messageObserverJob?.cancel()
        messageObserverJob = scope.launch {
            sessionRepository.observeMessages(sessionId).collect { list ->
                val latestAssistant = list.lastOrNull { it.role == MessageRole.ASSISTANT }?.content.orEmpty()
                _snapshot.update {
                    it.copy(
                        messages = list,
                        lastAssistantReply = latestAssistant.ifBlank { it.lastAssistantReply }
                    )
                }
            }
        }
    }

    fun startSession() {
        scope.launch {
            runCatching { ensureConnected(useFallback = false) }
        }
    }

    fun sendPrompt(rawPrompt: String) {
        val prompt = rawPrompt.trim()
        if (prompt.isEmpty()) return

        // Barge-in: immediately interrupt any ongoing response & voice playback.
        interruptCurrentTurn(recordInterruption = true)

        activeTurnJob = scope.launch {
            try {
                val sessionId = ensureConnected(useFallback = _snapshot.value.isUsingFallback)
                val prefs = _settings.value
                val frameCount = _snapshot.value.frameTelemetry.framesSent
                val isFirstUserMessage = _snapshot.value.messages.none { it.role == MessageRole.USER }

                val userMsg = ChatMessage(
                    sessionId = sessionId,
                    role = MessageRole.USER,
                    content = prompt,
                    modelId = _snapshot.value.activeModel.id,
                    frameCountAtTurn = frameCount
                )
                sessionRepository.appendMessage(userMsg)
                if (isFirstUserMessage) {
                    sessionRepository.updateTitle(sessionId, prompt)
                }

                _snapshot.update {
                    it.copy(
                        isGenerating = true,
                        streamingDraft = "",
                        statusNotice = null
                    )
                }

                val hasRecentFrame = (System.currentTimeMillis() - _snapshot.value.frameTelemetry.lastFrameTimestampMs) < 10_000L
                val finalBuffer = StringBuilder()

                aiRepository.streamTurn(
                    prompt = prompt,
                    model = _snapshot.value.activeModel,
                    frameTelemetry = _snapshot.value.frameTelemetry,
                    hasRecentFrame = hasRecentFrame,
                    privacyShieldActive = prefs.privacyShieldActive,
                    includeTranscript = prefs.includeTranscripts
                ).collect { event ->
                    when (event) {
                        is LiveResponseEvent.TextChunk -> {
                            finalBuffer.append(event.delta)
                            _snapshot.update {
                                it.copy(streamingDraft = finalBuffer.toString())
                            }
                        }

                        is LiveResponseEvent.Completed -> {
                            val replyText = event.fullText.ifBlank { finalBuffer.toString() }
                            sessionRepository.appendMessage(
                                ChatMessage(
                                    sessionId = sessionId,
                                    role = MessageRole.ASSISTANT,
                                    content = replyText,
                                    modelId = event.modelId,
                                    isPlaceholder = event.isPlaceholder,
                                    frameCountAtTurn = _snapshot.value.frameTelemetry.framesSent
                                )
                            )
                            _snapshot.update {
                                it.copy(
                                    isGenerating = false,
                                    streamingDraft = "",
                                    lastAssistantReply = replyText
                                )
                            }
                            if (prefs.voiceOutputEnabled && !prefs.isMuted) {
                                voiceEngine.speak(replyText)
                            }
                        }

                        is LiveResponseEvent.Error -> {
                            if (event.isTransient && !_snapshot.value.isUsingFallback) {
                                _snapshot.update {
                                    it.copy(
                                        isGenerating = false,
                                        streamingDraft = "",
                                        statusNotice = "Primary busy — failing over to ${prefs.fallbackModel.id}"
                                    )
                                }
                                ensureConnected(useFallback = true)
                            } else {
                                _snapshot.update {
                                    it.copy(
                                        isGenerating = false,
                                        streamingDraft = "",
                                        connectionState = SessionConnectionState.ERROR,
                                        statusNotice = event.message
                                    )
                                }
                            }
                        }
                    }
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                _snapshot.update {
                    it.copy(
                        isGenerating = false,
                        streamingDraft = "",
                        statusNotice = e.message ?: "Live turn failed."
                    )
                }
            }
        }
    }

    /**
     * Barge-in interruption: halts active streaming generation and TTS speech immediately.
     */
    fun interruptCurrentTurn(recordInterruption: Boolean = false) {
        val wasActive = _snapshot.value.isGenerating || _snapshot.value.isSpeaking
        val partialDraft = _snapshot.value.streamingDraft.trim()
        val sessionId = _snapshot.value.activeSessionId

        activeTurnJob?.cancel()
        activeTurnJob = null
        voiceEngine.stop()

        scope.launch {
            aiRepository.interrupt()
            if (recordInterruption && partialDraft.isNotBlank() && sessionId != null) {
                sessionRepository.appendMessage(
                    ChatMessage(
                        sessionId = sessionId,
                        role = MessageRole.ASSISTANT,
                        content = "$partialDraft [Interrupted]",
                        modelId = _snapshot.value.activeModel.id,
                        isPlaceholder = aiRepository.isPlaceholderBackend,
                        wasInterrupted = true,
                        frameCountAtTurn = _snapshot.value.frameTelemetry.framesSent
                    )
                )
            }
        }

        _snapshot.update {
            it.copy(
                isGenerating = false,
                isSpeaking = false,
                streamingDraft = "",
                statusNotice = if (wasActive) "Response interrupted (barge-in)." else it.statusNotice
            )
        }
    }

    /**
     * Simulates a clean session drop + automatic resumption with backoff while keeping token & transcript.
     */
    fun reconnectWithResumption(useFallbackModel: Boolean = false) {
        reconnectJob?.cancel()
        interruptCurrentTurn(recordInterruption = false)
        reconnectJob = scope.launch {
            val attempts = _snapshot.value.reconnectAttempts + 1
            _snapshot.update {
                it.copy(
                    connectionState = SessionConnectionState.RECONNECTING,
                    reconnectAttempts = attempts,
                    statusNotice = if (useFallbackModel) {
                        "Switching to fallback ${_settings.value.fallbackModel.id}…"
                    } else {
                        "Resuming session with token ${_snapshot.value.resumeToken.ifBlank { "new" }}…"
                    }
                )
            }
            val backoffMs = (400L * attempts).coerceAtMost(2000L)
            delay(backoffMs)
            runCatching {
                ensureConnected(useFallback = useFallbackModel)
            }.onSuccess {
                val activeModel = _snapshot.value.activeModel
                _snapshot.update {
                    it.copy(
                        statusNotice = "Resumed on ${activeModel.id} (token ${it.resumeToken})."
                    )
                }
            }
        }
    }

    fun startNewSession() {
        val previousId = _snapshot.value.activeSessionId
        interruptCurrentTurn(recordInterruption = false)
        messageObserverJob?.cancel()
        scope.launch {
            if (previousId != null) {
                sessionRepository.endSession(previousId)
            }
            _snapshot.update {
                it.copy(
                    activeSessionId = null,
                    connectionState = SessionConnectionState.DISCONNECTED,
                    isUsingFallback = false,
                    resumeToken = "",
                    reconnectAttempts = 0,
                    streamingDraft = "",
                    lastAssistantReply = "",
                    statusNotice = "Ready for a new session.",
                    messages = emptyList()
                )
            }
        }
    }

    fun disconnectAll() {
        val previousId = _snapshot.value.activeSessionId
        reconnectJob?.cancel()
        interruptCurrentTurn(recordInterruption = false)
        messageObserverJob?.cancel()
        scope.launch {
            aiRepository.disconnect()
            if (previousId != null) {
                sessionRepository.endSession(previousId)
            }
            _snapshot.update {
                it.copy(
                    activeSessionId = null,
                    connectionState = SessionConnectionState.DISCONNECTED,
                    isGenerating = false,
                    isSpeaking = false,
                    streamingDraft = "",
                    frameTelemetry = FrameTelemetry(captureStatus = CaptureStatus.OFF),
                    statusNotice = "Disconnected cleanly."
                )
            }
        }
    }

    fun onCaptureStatusChanged(status: CaptureStatus) {
        if (status == CaptureStatus.OFF) {
            recentFrameTimestamps.clear()
        }
        _snapshot.update {
            it.copy(
                frameTelemetry = it.frameTelemetry.copy(
                    captureStatus = status,
                    actualFps = if (status == CaptureStatus.CAPTURING) it.frameTelemetry.actualFps else 0f
                )
            )
        }
    }

    fun onCompressedFrame(jpegBytes: ByteArray, width: Int, height: Int) {
        if (_settings.value.privacyShieldActive) {
            _snapshot.update {
                it.copy(
                    frameTelemetry = it.frameTelemetry.copy(
                        captureStatus = CaptureStatus.PRIVACY_SHIELD,
                        actualFps = 0f
                    )
                )
            }
            return
        }

        val now = System.currentTimeMillis()
        recentFrameTimestamps.addLast(now)
        while (recentFrameTimestamps.isNotEmpty() && now - recentFrameTimestamps.first() > 4000L) {
            recentFrameTimestamps.removeFirst()
        }
        val measuredFps = if (recentFrameTimestamps.size >= 2) {
            val spanSec = (now - recentFrameTimestamps.first()).coerceAtLeast(1L) / 1000f
            ((recentFrameTimestamps.size - 1) / spanSec).coerceIn(0f, 10f)
        } else {
            _settings.value.frameRateFps
        }

        val currentTelemetry = _snapshot.value.frameTelemetry
        val newFrameCount = currentTelemetry.framesSent + 1
        _snapshot.update {
            it.copy(
                frameTelemetry = currentTelemetry.copy(
                    captureStatus = CaptureStatus.CAPTURING,
                    framesSent = newFrameCount,
                    lastFrameBytes = jpegBytes.size,
                    lastFrameWidth = width,
                    lastFrameHeight = height,
                    lastFrameTimestampMs = now,
                    actualFps = measuredFps,
                    totalBytesSent = currentTelemetry.totalBytesSent + jpegBytes.size
                )
            )
        }

        scope.launch {
            aiRepository.onScreenFrame(jpegBytes, width, height)
            _snapshot.value.activeSessionId?.let { sessionId ->
                sessionRepository.updateFrameCount(sessionId, newFrameCount)
            }
        }
    }

    fun setOverlayActive(active: Boolean) {
        _snapshot.update { it.copy(overlayActive = active) }
    }

    fun toggleMute() {
        scope.launch {
            val next = !_settings.value.isMuted
            preferencesManager.setMuted(next)
            if (next) voiceEngine.stop()
        }
    }

    fun toggleVoiceOutput() {
        scope.launch {
            val next = !_settings.value.voiceOutputEnabled
            preferencesManager.setVoiceOutputEnabled(next)
            if (!next) voiceEngine.stop()
        }
    }

    fun togglePrivacyShield() {
        scope.launch {
            preferencesManager.setPrivacyShield(!_settings.value.privacyShieldActive)
        }
    }

    fun switchPrimaryModel(model: LiveModelOption) {
        scope.launch {
            preferencesManager.setPrimaryModel(model)
            val useFallback = model == _settings.value.fallbackModel && model != _settings.value.primaryModel
            _snapshot.update {
                it.copy(
                    activeModel = model,
                    isUsingFallback = useFallback,
                    statusNotice = "Target model set to ${model.id}"
                )
            }
        }
    }

    fun replayMessageVoice(text: String) {
        if (_settings.value.voiceOutputEnabled && !_settings.value.isMuted) {
            voiceEngine.speak(text)
        }
    }

    fun dismissNotice() {
        _snapshot.update { it.copy(statusNotice = null) }
    }
}
