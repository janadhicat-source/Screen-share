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
 * Stateful orchestrator for the real-time Gemini Live WebSocket session:
 * - Bridges FirebaseLiveSessionRepository (`gemini-4-live` / `gemini-3.8-live` native audio)
 * - Streams compressed screen frames continuously over the live socket
 * - Streams optional 16kHz PCM microphone input for hands-free voice chat
 * - Persists input & output transcripts cleanly to offline Room storage
 */
class LiveSessionManager(
    private val aiRepository: AiRepository,
    private val voiceEngine: VoiceOutputEngine,
    private val micStreamer: LiveMicStreamer,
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

    private var messageObserverJob: Job? = null
    private var reconnectJob: Job? = null
    private val recentFrameTimestamps = ArrayDeque<Long>()

    private val assistantDraftBuffer = StringBuilder()
    private val userTranscriptBuffer = StringBuilder()

    init {
        scope.launch {
            preferencesManager.settingsFlow.collect { updated ->
                _settings.value = updated
                voiceEngine.setSpeechRate(updated.speechRate)
                val muteOutput = !updated.voiceOutputEnabled || updated.isMuted
                aiRepository.setAudioMuted(muteOutput)
                if (muteOutput) {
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
            aiRepository.isSpeakingAudio.collect { speaking ->
                _snapshot.update { it.copy(isSpeaking = speaking) }
            }
        }

        scope.launch {
            aiRepository.events.collect { event ->
                handleLiveEvent(event)
            }
        }
    }

    private suspend fun handleLiveEvent(event: LiveServerEvent) {
        when (event) {
            is LiveServerEvent.Connected -> {
                _snapshot.update {
                    it.copy(
                        connectionState = SessionConnectionState.CONNECTED,
                        statusNotice = null
                    )
                }
            }

            is LiveServerEvent.InputTranscript -> {
                userTranscriptBuffer.append(event.text)
                // Flush spoken user utterance when substantive text arrives cleanly.
                val text = userTranscriptBuffer.toString().trim()
                if (text.endsWith(".") || text.endsWith("?") || text.endsWith("!")) {
                    flushUserTranscript()
                }
            }

            is LiveServerEvent.OutputTranscriptDelta -> {
                flushUserTranscript()
                assistantDraftBuffer.append(event.delta)
                val draft = assistantDraftBuffer.toString()
                _snapshot.update {
                    it.copy(
                        isGenerating = true,
                        streamingDraft = draft,
                        lastAssistantReply = draft
                    )
                }
            }

            is LiveServerEvent.TurnComplete -> {
                flushUserTranscript()
                val finalReply = assistantDraftBuffer.toString().trim()
                assistantDraftBuffer.clear()
                val sessionId = _snapshot.value.activeSessionId
                if (finalReply.isNotBlank() && sessionId != null) {
                    sessionRepository.appendMessage(
                        ChatMessage(
                            sessionId = sessionId,
                            role = MessageRole.ASSISTANT,
                            content = finalReply,
                            modelId = event.modelId,
                            isPlaceholder = false,
                            frameCountAtTurn = _snapshot.value.frameTelemetry.framesSent
                        )
                    )
                }
                _snapshot.update {
                    it.copy(
                        isGenerating = false,
                        streamingDraft = "",
                        lastAssistantReply = finalReply.ifBlank { it.lastAssistantReply }
                    )
                }
            }

            is LiveServerEvent.Interrupted -> {
                savePartialAssistantAsInterrupted()
                _snapshot.update {
                    it.copy(
                        isGenerating = false,
                        isSpeaking = false,
                        streamingDraft = "",
                        statusNotice = "Interrupted (barge-in)."
                    )
                }
            }

            is LiveServerEvent.GoAway -> {
                _snapshot.update { it.copy(statusNotice = event.reason) }
                reconnectWithResumption(useFallbackModel = _snapshot.value.isUsingFallback)
            }

            is LiveServerEvent.Error -> {
                savePartialAssistantAsInterrupted()
                _snapshot.update {
                    it.copy(
                        isGenerating = false,
                        streamingDraft = "",
                        connectionState = if (event.isTransient) {
                            SessionConnectionState.RECONNECTING
                        } else {
                            SessionConnectionState.ERROR
                        },
                        statusNotice = event.message
                    )
                }
            }

            is LiveServerEvent.Disconnected -> {
                stopMic()
                if (_snapshot.value.connectionState == SessionConnectionState.CONNECTED) {
                    _snapshot.update {
                        it.copy(
                            connectionState = SessionConnectionState.DISCONNECTED,
                            isGenerating = false
                        )
                    }
                }
            }
        }
    }

    private suspend fun flushUserTranscript() {
        val spoken = userTranscriptBuffer.toString().trim()
        userTranscriptBuffer.clear()
        val sessionId = _snapshot.value.activeSessionId ?: return
        if (spoken.isBlank()) return
        val isFirst = _snapshot.value.messages.none { it.role == MessageRole.USER }
        sessionRepository.appendMessage(
            ChatMessage(
                sessionId = sessionId,
                role = MessageRole.USER,
                content = spoken,
                modelId = _snapshot.value.activeModel.id,
                frameCountAtTurn = _snapshot.value.frameTelemetry.framesSent
            )
        )
        if (isFirst) {
            sessionRepository.updateTitle(sessionId, spoken)
        }
    }

    private suspend fun savePartialAssistantAsInterrupted() {
        val partial = assistantDraftBuffer.toString().trim()
        assistantDraftBuffer.clear()
        val sessionId = _snapshot.value.activeSessionId
        if (partial.isNotBlank() && sessionId != null) {
            sessionRepository.appendMessage(
                ChatMessage(
                    sessionId = sessionId,
                    role = MessageRole.ASSISTANT,
                    content = "$partial [Interrupted]",
                    modelId = _snapshot.value.activeModel.id,
                    isPlaceholder = false,
                    wasInterrupted = true,
                    frameCountAtTurn = _snapshot.value.frameTelemetry.framesSent
                )
            )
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
            val errMsg = err.message.orEmpty()
            val isConfigOrAuth = errMsg.contains("app check", ignoreCase = true) ||
                errMsg.contains("google-services.json", ignoreCase = true) ||
                errMsg.contains("403") ||
                errMsg.contains("401")
            if (!isConfigOrAuth && !useFallback && prefs.fallbackModel != prefs.primaryModel) {
                return ensureConnected(useFallback = true)
            }
            _snapshot.update {
                it.copy(
                    connectionState = SessionConnectionState.ERROR,
                    statusNotice = errMsg.ifBlank { "Unable to connect live session." }
                )
            }
            throw err
        }

        val sessionId = existingId ?: sessionRepository.createSession(
            title = "Live Voice Session",
            modelId = targetModel.id,
            resumeToken = resumeToken
        )

        if (existingId != null) {
            sessionRepository.updateModel(sessionId, targetModel.id)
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
                    "Connected to fallback ${targetModel.id}"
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

        scope.launch {
            try {
                // Instant barge-in flush before starting the new turn.
                interruptCurrentTurn(recordInterruption = true)

                val sessionId = ensureConnected(useFallback = _snapshot.value.isUsingFallback)
                val frameCount = _snapshot.value.frameTelemetry.framesSent
                val isFirstUserMessage = _snapshot.value.messages.none { it.role == MessageRole.USER }

                sessionRepository.appendMessage(
                    ChatMessage(
                        sessionId = sessionId,
                        role = MessageRole.USER,
                        content = prompt,
                        modelId = _snapshot.value.activeModel.id,
                        frameCountAtTurn = frameCount
                    )
                )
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

                aiRepository.sendTextTurn(prompt)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                _snapshot.update {
                    it.copy(
                        isGenerating = false,
                        streamingDraft = "",
                        connectionState = SessionConnectionState.ERROR,
                        statusNotice = e.message ?: "Live turn failed."
                    )
                }
            }
        }
    }

    fun startMic() {
        scope.launch {
            val connected = runCatching { ensureConnected(useFallback = _snapshot.value.isUsingFallback) }
            if (connected.isFailure) return@launch

            val started = micStreamer.start(
                scope = scope,
                onChunk = { pcmBytes ->
                    aiRepository.sendAudioChunk(pcmBytes)
                },
                onError = { err ->
                    _snapshot.update {
                        it.copy(
                            isMicActive = false,
                            statusNotice = err
                        )
                    }
                }
            )
            _snapshot.update {
                it.copy(
                    isMicActive = started,
                    statusNotice = if (started) "Live mic active — speak anytime." else it.statusNotice
                )
            }
        }
    }

    fun stopMic() {
        micStreamer.stop()
        if (_snapshot.value.isMicActive) {
            _snapshot.update { it.copy(isMicActive = false) }
        }
    }

    fun interruptCurrentTurn(recordInterruption: Boolean = false) {
        val wasActive = _snapshot.value.isGenerating || _snapshot.value.isSpeaking
        voiceEngine.stop()
        scope.launch {
            aiRepository.interrupt()
            if (recordInterruption) {
                savePartialAssistantAsInterrupted()
            } else {
                assistantDraftBuffer.clear()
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
                        "Reconnecting live session…"
                    }
                )
            }
            val backoffMs = (350L * attempts).coerceAtMost(1800L)
            delay(backoffMs)
            runCatching {
                ensureConnected(useFallback = useFallbackModel)
            }.onSuccess {
                val activeModel = _snapshot.value.activeModel
                _snapshot.update {
                    it.copy(statusNotice = "Live on ${activeModel.id} (voice: ${activeModel.defaultVoice}).")
                }
            }
        }
    }

    fun startNewSession() {
        val previousId = _snapshot.value.activeSessionId
        stopMic()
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
                    isUsingFallback = false,
                    isMicActive = false,
                    resumeToken = "",
                    reconnectAttempts = 0,
                    streamingDraft = "",
                    lastAssistantReply = "",
                    statusNotice = "Ready for a new live voice session.",
                    messages = emptyList()
                )
            }
        }
    }

    fun disconnectAll() {
        val previousId = _snapshot.value.activeSessionId
        reconnectJob?.cancel()
        stopMic()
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
                    isMicActive = false,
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

        scope.launch(Dispatchers.IO) {
            aiRepository.sendScreenFrame(jpegBytes, width, height)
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
            aiRepository.setAudioMuted(next)
            if (next) voiceEngine.stop()
        }
    }

    fun toggleVoiceOutput() {
        scope.launch {
            val next = !_settings.value.voiceOutputEnabled
            preferencesManager.setVoiceOutputEnabled(next)
            aiRepository.setAudioMuted(!next)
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
            val wasConnected = _snapshot.value.connectionState == SessionConnectionState.CONNECTED
            _snapshot.update {
                it.copy(
                    activeModel = model,
                    isUsingFallback = false,
                    statusNotice = "Target model set to ${model.id} (${model.defaultVoice})."
                )
            }
            if (wasConnected) {
                reconnectWithResumption(useFallbackModel = false)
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
