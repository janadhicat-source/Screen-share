package com.example.di

import android.content.Context
import com.example.data.live.AiRepository
import com.example.data.live.LiveSessionManager
import com.example.data.live.PlaceholderLiveSessionRepository
import com.example.data.live.VoiceOutputEngine
import com.example.data.local.PreferencesManager
import com.example.data.local.ScreenPulseDatabase
import com.example.data.local.SessionRepository

class AppContainer(context: Context) {
    private val appContext = context.applicationContext

    val database: ScreenPulseDatabase by lazy {
        ScreenPulseDatabase.getInstance(appContext)
    }

    val sessionRepository: SessionRepository by lazy {
        SessionRepository(database.sessionDao())
    }

    val preferencesManager: PreferencesManager by lazy {
        PreferencesManager(appContext)
    }

    val voiceOutputEngine: VoiceOutputEngine by lazy {
        VoiceOutputEngine(appContext)
    }

    val aiRepository: AiRepository by lazy {
        PlaceholderLiveSessionRepository()
    }

    val liveSessionManager: LiveSessionManager by lazy {
        LiveSessionManager(
            aiRepository = aiRepository,
            voiceEngine = voiceOutputEngine,
            sessionRepository = sessionRepository,
            preferencesManager = preferencesManager
        )
    }
}
