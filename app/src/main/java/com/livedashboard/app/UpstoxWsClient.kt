package com.livedashboard.app

import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import okio.ByteString
import okio.ByteString.Companion.encodeUtf8
import org.json.JSONArray
import org.json.JSONObject
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.util.UUID
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import kotlin.math.min

data class LtpcTick(
    val ltp: Double,
    val ltt: Long,
    val ltq: Long,
    val cp: Double?
)

class UpstoxWsClient(
    private val onStatus: (status: String, error: String?) -> Unit,
    private val onTicks: (curTsMs: Long, ticks: Map<String, LtpcTick>) -> Unit
) {
    companion object {
        private const val AUTH_URL = "https://api.upstox.com/v3/feed/market-data-feed/authorize"

        private val wsHttp by lazy {
            OkHttpClient.Builder()
                .connectTimeout(15, TimeUnit.SECONDS)
                .readTimeout(0, TimeUnit.MILLISECONDS)
                .pingInterval(25, TimeUnit.SECONDS)
                .build()
        }

        private val authHttp by lazy {
            OkHttpClient.Builder()
                .connectTimeout(15, TimeUnit.SECONDS)
                .readTimeout(15, TimeUnit.SECONDS)
                .build()
        }

        // Zero-dependency Protobuf wire decoder for Upstox MarketDataFeedV3 FeedResponse
        private fun readVarint(buf: ByteArray, start: Int): Pair<Long, Int> {
            var pos = start
            var value = 0L
            var shift = 0
            while (pos < buf.size) {
                val b = buf[pos++].toInt() and 0xFF
                value = value or ((b and 0x7F).toLong() shl shift)
                if ((b and 0x80) == 0) return value to pos
                shift += 7
            }
            return value to pos
        }

        private fun readDoubleLE(buf: ByteArray, offset: Int): Double =
            ByteBuffer.wrap(buf, offset, 8).order(ByteOrder.LITTLE_ENDIAN).double

        private fun iterFields(buf: ByteArray, start: Int = 0, end: Int = buf.size, cb: (fno: Int, wt: Int, vNum: Long, s: Int, e: Int) -> Unit) {
            var pos = start
            while (pos < end) {
                val (tag, p1) = readVarint(buf, pos)
                pos = p1
                val fno = (tag ushr 3).toInt()
                val wt = (tag and 7L).toInt()
                when (wt) {
                    0 -> {
                        val (v, p2) = readVarint(buf, pos)
                        pos = p2
                        cb(fno, wt, v, 0, 0)
                    }
                    1 -> {
                        if (pos + 8 > end) return
                        cb(fno, wt, 0L, pos, pos + 8)
                        pos += 8
                    }
                    2 -> {
                        val (ln, p2) = readVarint(buf, pos)
                        val len = ln.toInt()
                        pos = p2
                        if (len < 0 || pos + len > end) return
                        cb(fno, wt, 0L, pos, pos + len)
                        pos += len
                    }
                    5 -> {
                        if (pos + 4 > end) return
                        cb(fno, wt, 0L, pos, pos + 4)
                        pos += 4
                    }
                    else -> return
                }
            }
        }

        private fun decodeLtpc(buf: ByteArray, start: Int, end: Int): LtpcTick? {
            var ltp: Double? = null
            var ltt = 0L
            var ltq = 0L
            var cp: Double? = null
            iterFields(buf, start, end) { fno, wt, vNum, s, _ ->
                when {
                    fno == 1 && wt == 1 -> ltp = readDoubleLE(buf, s)
                    fno == 2 && wt == 0 -> ltt = vNum
                    fno == 3 && wt == 0 -> ltq = vNum
                    fno == 4 && wt == 1 -> cp = readDoubleLE(buf, s)
                }
            }
            val px = ltp ?: return null
            return LtpcTick(px, ltt, ltq, cp)
        }

        fun decodeFeedResponse(buf: ByteArray): Pair<Long, Map<String, LtpcTick>> {
            var curTs = 0L
            val out = hashMapOf<String, LtpcTick>()
            iterFields(buf) { fno, wt, vNum, s, e ->
                if (fno == 3 && wt == 0) {
                    curTs = vNum
                } else if (fno == 2 && wt == 2) {
                    var key = ""
                    var tick: LtpcTick? = null
                    iterFields(buf, s, e) { mf, mw, _, ms, me ->
                        if (mf == 1 && mw == 2) {
                            key = String(buf, ms, me - ms, Charsets.UTF_8)
                        } else if (mf == 2 && mw == 2) {
                            iterFields(buf, ms, me) { ff, fw, _, fs, fe ->
                                if (ff == 1 && fw == 2) {
                                    tick = decodeLtpc(buf, fs, fe)
                                } else if (ff == 2 && fw == 2 && tick == null) {
                                    iterFields(buf, fs, fe) { sf, sw, _, ss, se ->
                                        if ((sf == 1 || sf == 2) && sw == 2 && tick == null) {
                                            iterFields(buf, ss, se) { lf, lw, _, ls, le ->
                                                if (lf == 1 && lw == 2) tick = decodeLtpc(buf, ls, le)
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                    if (key.isNotEmpty() && tick != null) out[key] = tick!!
                }
            }
            return curTs to out
        }
    }

    private val lock = Any()
    private val exec = Executors.newSingleThreadExecutor()
    @Volatile private var desiredEnabled = false
    @Volatile private var pausedByLifecycle = false
    @Volatile private var token = ""
    @Volatile private var desiredKeys: List<String> = emptyList()
    @Volatile private var ws: WebSocket? = null
    @Volatile private var connected = false
    @Volatile private var subbedKeys: Set<String> = emptySet()
    @Volatile private var connecting = false
    private var genSeq = 0
    private var backoffMs = 2000L

    fun isConnected(): Boolean = connected

    fun configure(enabled: Boolean, wsToken: String, keys: List<String>) {
        var needStop = false
        var needStart = false
        var needResub = false
        synchronized(lock) {
            val cleanTok = wsToken.trim()
            val cleanKeys = keys.filter { it.isNotEmpty() }.distinct()
            val authChanged = cleanTok != token || enabled != desiredEnabled
            desiredEnabled = enabled
            token = cleanTok
            desiredKeys = cleanKeys
            if (!desiredEnabled || token.isEmpty() || desiredKeys.isEmpty()) {
                genSeq++
                needStop = true
            } else if (authChanged) {
                genSeq++
                needStop = true
                needStart = true
            } else if (connected && cleanKeys.toSet() != subbedKeys) {
                needResub = true
            } else if (!connected && !connecting && !pausedByLifecycle) {
                needStart = true
            }
        }
        if (needStop) closeActiveWs(if (!desiredEnabled) "paused" else "idle")
        if (needResub) sendSubscriptionUpdate()
        if (needStart && !pausedByLifecycle) startConnect(genSeq)
    }

    fun setLifecyclePaused(paused: Boolean) {
        var needStart = false
        var needStop = false
        synchronized(lock) {
            if (pausedByLifecycle == paused) return
            pausedByLifecycle = paused
            if (paused) {
                genSeq++
                needStop = true
            } else if (desiredEnabled && token.isNotEmpty() && desiredKeys.isNotEmpty() && !connected && !connecting) {
                genSeq++
                needStart = true
            }
        }
        if (needStop) closeActiveWs(if (desiredEnabled) "idle" else "paused")
        if (needStart) startConnect(genSeq)
    }

    fun shutdown() {
        synchronized(lock) {
            desiredEnabled = false
            genSeq++
        }
        closeActiveWs("idle")
        exec.shutdownNow()
    }

    private fun closeActiveWs(nextStatus: String) {
        val old = ws
        val oldKeys = subbedKeys
        ws = null
        connected = false
        connecting = false
        subbedKeys = emptySet()
        if (old != null) {
            try {
                if (oldKeys.isNotEmpty()) sendCtrl(old, "unsub", oldKeys.toList())
            } catch (_: Exception) {
            }
            try {
                old.close(1000, "Client stop")
            } catch (_: Exception) {
            }
        }
        onStatus(nextStatus, null)
    }

    private fun sendCtrl(socket: WebSocket, method: String, instKeys: List<String>) {
        if (instKeys.isEmpty()) return
        for (chunk in instKeys.chunked(500)) {
            val payload = JSONObject().apply {
                put("guid", UUID.randomUUID().toString().replace("-", "").take(14))
                put("method", method)
                put("data", JSONObject().apply {
                    put("mode", "ltpc")
                    put("instrumentKeys", JSONArray(chunk))
                })
            }.toString()
            socket.send(payload.encodeUtf8())
        }
    }

    private fun sendSubscriptionUpdate() {
        val socket = ws ?: return
        if (!connected) return
        val next = desiredKeys.toSet()
        val cur = subbedKeys
        val toUnsub = (cur - next).toList()
        val toSub = (next - cur).toList()
        try {
            if (toUnsub.isNotEmpty()) sendCtrl(socket, "unsub", toUnsub)
            if (toSub.isNotEmpty()) sendCtrl(socket, "sub", toSub)
            subbedKeys = next
        } catch (_: Exception) {
        }
    }

    private fun startConnect(seq: Int) {
        exec.submit {
            if (seq != genSeq || !desiredEnabled || pausedByLifecycle || token.isEmpty()) return@submit
            connecting = true
            onStatus("connecting", null)
            try {
                val req = Request.Builder()
                    .url(AUTH_URL)
                    .header("Authorization", "Bearer $token")
                    .header("Accept", "application/json")
                    .build()
                val wsUri = authHttp.newCall(req).execute().use { r ->
                    if (r.code == 401 || r.code == 403) {
                        throw TokenRejectedError("WS token rejected (HTTP ${r.code}). Update token in WebSocket API.")
                    }
                    if (!r.isSuccessful) throw RuntimeException("WS authorize HTTP ${r.code}")
                    val j = JSONObject(r.body?.string() ?: "{}")
                    val d = j.optJSONObject("data")
                    d?.optString("authorizedRedirectUri")?.ifEmpty { d.optString("authorized_redirect_uri") } ?: ""
                }
                if (wsUri.isEmpty()) throw RuntimeException("Empty WebSocket redirect URI")
                if (seq != genSeq || !desiredEnabled || pausedByLifecycle) {
                    connecting = false
                    return@submit
                }
                val wsReq = Request.Builder().url(wsUri).build()
                wsHttp.newWebSocket(wsReq, object : WebSocketListener() {
                    override fun onOpen(webSocket: WebSocket, response: Response) {
                        if (seq != genSeq) {
                            webSocket.close(1000, "Stale")
                            return
                        }
                        ws = webSocket
                        connected = true
                        connecting = false
                        backoffMs = 2000L
                        val target = desiredKeys
                        sendCtrl(webSocket, "sub", target)
                        subbedKeys = target.toSet()
                        onStatus("connected", null)
                    }

                    override fun onMessage(webSocket: WebSocket, bytes: ByteString) {
                        if (seq != genSeq) return
                        try {
                            val (curTs, ticks) = decodeFeedResponse(bytes.toByteArray())
                            if (ticks.isNotEmpty()) onTicks(curTs, ticks)
                        } catch (_: Throwable) {
                        }
                    }

                    override fun onClosing(webSocket: WebSocket, code: Int, reason: String) {
                        webSocket.close(1000, null)
                    }

                    override fun onClosed(webSocket: WebSocket, code: Int, reason: String) {
                        handleDrop(seq, null)
                    }

                    override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
                        handleDrop(seq, t.message ?: "WebSocket connection failed")
                    }
                })
            } catch (e: TokenRejectedError) {
                connecting = false
                connected = false
                onStatus("error", e.message)
            } catch (e: Throwable) {
                connecting = false
                connected = false
                onStatus("error", e.message ?: "WS auth error")
                scheduleRetry(seq)
            }
        }
    }

    private fun handleDrop(seq: Int, err: String?) {
        val shouldRetry: Boolean
        synchronized(lock) {
            if (seq != genSeq) return
            ws = null
            connected = false
            connecting = false
            subbedKeys = emptySet()
            shouldRetry = desiredEnabled && !pausedByLifecycle && token.isNotEmpty()
        }
        onStatus(if (shouldRetry) "connecting" else if (!desiredEnabled) "paused" else "idle", err)
        if (shouldRetry) scheduleRetry(seq)
    }

    private fun scheduleRetry(seq: Int) {
        val delay = backoffMs
        backoffMs = min(30000L, backoffMs * 2L)
        exec.submit {
            try {
                Thread.sleep(delay)
            } catch (_: InterruptedException) {
                return@submit
            }
            if (seq == genSeq && desiredEnabled && !pausedByLifecycle && !connected && !connecting) {
                startConnect(seq)
            }
        }
    }
}
