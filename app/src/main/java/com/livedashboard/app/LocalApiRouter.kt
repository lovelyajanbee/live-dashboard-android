package com.livedashboard.app

import android.content.Context
import org.json.JSONArray
import org.json.JSONObject
import java.net.URLDecoder
import java.time.Instant
import java.time.LocalDate
import java.time.ZonedDateTime
import java.util.concurrent.Callable
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlin.math.abs
import kotlin.math.max
import kotlin.math.min
import kotlin.math.round

class LocalApiRouter(
    private val ctx: Context,
    private val onJsEvent: ((String) -> Unit)? = null
) {
    private val db = MarketDb(ctx)
    private val syncRunner = Executors.newSingleThreadExecutor()
    private val syncWorkerPool = Executors.newFixedThreadPool(8)
    private val bgPool = Executors.newCachedThreadPool()
    private val scheduler: ScheduledExecutorService = Executors.newSingleThreadScheduledExecutor()
    private val wsFlushScheduler: ScheduledExecutorService = Executors.newSingleThreadScheduledExecutor()
    private val syncRunning = AtomicBoolean(false)
    private val pdSyncRunning = AtomicBoolean(false)
    private val histSyncRunning = AtomicBoolean(false)
    @Volatile private var instNeedsRefresh = false

    private val stateLock = Any()
    @Volatile private var mode = "mock"
    @Volatile private var upstoxProvider: UpstoxClient? = null
    private val mockProvider = MockDataProvider()
    private var symbols: List<String> = emptyList()
    private var keys: Map<String, String> = emptyMap()
    private val candles = ConcurrentHashMap<String, List<Bar>>()
    private val prevHl = ConcurrentHashMap<String, PrevHl>()
    private val ltp = ConcurrentHashMap<String, Double>()
    private val livePrevClose = ConcurrentHashMap<String, Double>()
    private val scorePeaks = ConcurrentHashMap<String, MutableMap<String, Double>>()
    private val optCache = ConcurrentHashMap<String, Pair<Long, JSONObject>>()
    private val wsDirty = ConcurrentHashMap<String, JSONObject>()

    @Volatile private var lastCandleSync: String? = null
    @Volatile private var lastLtpSync: String? = null
    @Volatile private var nextSyncAt: String? = null
    @Volatile private var lastError: String? = null
    @Volatile private var tokenError: String? = null
    @Volatile private var pdLoaded: Int = 0
    @Volatile private var pdTotal: Int = 0
    @Volatile private var pdError: String? = null
    @Volatile private var wsStatus: String = "idle"
    @Volatile private var wsError: String? = null

    private val wsClient = UpstoxWsClient(
        onStatus = { st, err ->
            wsStatus = st
            wsError = err
            emitWsStatus()
        },
        onTicks = { curTsMs, ticks ->
            val prov = upstoxProvider
            val keyMap = prov?.keyToSymbol ?: emptyMap()
            for ((ik, t) in ticks) {
                val sym = keyMap[ik] ?: continue
                ltp[sym] = t.ltp
                if (t.cp != null && t.cp > 0.0) livePrevClose[sym] = t.cp
                wsDirty[sym] = JSONObject().apply {
                    put("ltp", round(t.ltp * 100.0) / 100.0)
                    put("ltt", if (t.ltt > 0L) t.ltt else curTsMs)
                    if (t.cp != null && t.cp > 0.0) put("cp", round(t.cp * 100.0) / 100.0)
                }
            }
        }
    )

    private val started = AtomicBoolean(false)

    fun start() {
        if (!started.compareAndSet(false, true)) return
        initProvider()
        startScheduler()
    }

    fun emitCurrentWsStatus() {
        emitWsStatus()
    }

    fun shutdown() {
        scheduler.shutdownNow()
        wsFlushScheduler.shutdownNow()
        wsClient.shutdown()
        syncRunner.shutdownNow()
        syncWorkerPool.shutdownNow()
        bgPool.shutdownNow()
    }

    fun setWsLifecyclePaused(paused: Boolean) {
        wsClient.setLifecyclePaused(paused)
    }

    private fun isWsEnabled(): Boolean = db.getKv("ws_enabled") == "1"
    private fun wsToken(): String = (db.getKv("ws_token") ?: "").trim()

    private fun emitWsStatus() {
        val j = JSONObject().apply {
            put("status", wsStatus)
            put("enabled", isWsEnabled())
            put("error", wsError ?: JSONObject.NULL)
            put("count", if (mode == "upstox") keys.size else 0)
        }.toString()
        onJsEvent?.invoke("window.__onAndroidWsStatus && window.__onAndroidWsStatus($j);")
    }

    private fun applyWsConfig() {
        val enabled = isWsEnabled() && mode == "upstox"
        val tok = wsToken()
        val kList = if (enabled) keys.values.toList() else emptyList()
        wsClient.configure(enabled, tok, kList)
        emitWsStatus()
    }

    private fun loadWatchlistCsv(): List<String> {
        val out = mutableListOf<String>()
        ctx.assets.open("watchlist.csv").bufferedReader().useLines { lines ->
            lines.drop(1).forEach { line ->
                val sym = line.split(",").firstOrNull()?.trim()?.uppercase()
                if (!sym.isNullOrEmpty()) out.add(sym)
            }
        }
        return out
    }

    private fun initProvider() {
        val token = (db.getKv("upstox_token") ?: "").trim()
        val savedMode = db.getKv("mode")
        val targetMode = if (savedMode == "upstox" && token.isNotEmpty()) "upstox" else "mock"
        val fno = loadWatchlistCsv()

        var mapped: Map<String, String> = fno.associateWith { it }
        var needsRefresh = false
        var initErr: String? = null
        var client: UpstoxClient? = null
        if (targetMode == "upstox") {
            client = UpstoxClient(token, 15.0)
            val (cachedMap, _, stale) = client.loadCachedInstruments(db, fno)
            mapped = cachedMap
            needsRefresh = stale
        }
        instNeedsRefresh = needsRefresh

        val loaded = fno.filter { it in mapped }
        val cachedPd = if (targetMode == "upstox") loadPrevCache().toMutableMap() else hashMapOf()
        val restoredCandles = hashMapOf<String, List<Bar>>()
        if (targetMode == "upstox" && loaded.isNotEmpty()) {
            try {
                val latestDay = db.listDates().firstOrNull()
                if (latestDay != null) {
                    val (savedBars, savedPrev) = db.loadDayBars(latestDay)
                    val loadedSet = loaded.toHashSet()
                    for ((s, bars) in savedBars) {
                        if (s in loadedSet && bars.isNotEmpty()) restoredCandles[s] = bars
                    }
                    for ((s, ph) in savedPrev) {
                        if (s in loadedSet && !cachedPd.containsKey(s)) cachedPd[s] = ph
                    }
                }
            } catch (_: Exception) {
            }
        }
        synchronized(stateLock) {
            mode = targetMode
            upstoxProvider = client
            keys = mapped
            symbols = loaded
            candles.clear()
            candles.putAll(restoredCandles)
            ltp.clear()
            livePrevClose.clear()
            scorePeaks.clear()
            prevHl.clear()
            prevHl.putAll(cachedPd)
            optCache.clear()
            wsDirty.clear()
            pdTotal = loaded.size
            pdLoaded = loaded.count { cachedPd.containsKey(it) }
            lastCandleSync = null
            lastLtpSync = null
            lastError = initErr
            tokenError = null
            pdError = null
        }
        applyWsConfig()
    }

    private fun refreshInstrumentsIfNeeded() {
        val prov = upstoxProvider ?: return
        if (mode != "upstox") return
        if (!instNeedsRefresh && symbols.isNotEmpty()) return
        try {
            val fno = loadWatchlistCsv()
            val (mapped, _) = prov.loadInstruments(db, fno)
            val loaded = fno.filter { it in mapped }
            if (loaded.isNotEmpty()) {
                instNeedsRefresh = false
                val shouldRestore = symbols.isEmpty() && candles.isEmpty()
                synchronized(stateLock) {
                    keys = mapped
                    symbols = loaded
                    pdTotal = loaded.size
                    pdLoaded = loaded.count { prevHl.containsKey(it) }
                    lastError = null
                }
                if (shouldRestore) {
                    try {
                        val latestDay = db.listDates().firstOrNull()
                        if (latestDay != null) {
                            val (savedBars, savedPrev) = db.loadDayBars(latestDay)
                            for (s in loaded) {
                                val b = savedBars[s]
                                if (!b.isNullOrEmpty() && candles[s].isNullOrEmpty()) candles[s] = b
                                val ph = savedPrev[s]
                                if (ph != null && !prevHl.containsKey(s)) prevHl[s] = ph
                            }
                            pdLoaded = loaded.count { prevHl.containsKey(it) }
                        }
                    } catch (_: Exception) {
                    }
                }
                applyWsConfig()
            }
        } catch (e: Exception) {
            if (symbols.isEmpty()) lastError = "Instrument load error: ${e.message ?: e.javaClass.simpleName}"
        }
    }

    private fun loadPrevCache(): Map<String, PrevHl> {
        val raw = db.getKv("prev_hl_cache") ?: return emptyMap()
        return try {
            val j = JSONObject(raw)
            val out = hashMapOf<String, PrevHl>()
            for (s in j.keys()) {
                val o = j.optJSONObject(s) ?: continue
                out[s] = PrevHl(o.optString("for"), o.optString("date"), o.optDouble("high"), o.optDouble("low"), o.optDouble("close"))
            }
            out
        } catch (_: Exception) { emptyMap() }
    }

    private fun savePrevCache() {
        val j = JSONObject()
        for ((s, p) in prevHl) {
            j.put(s, JSONObject().apply {
                put("for", p.forDate); put("date", p.date); put("high", p.high); put("low", p.low); put("close", p.close)
            })
        }
        db.setKv("prev_hl_cache", j.toString())
    }

    private fun marketOpen(now: ZonedDateTime = ZonedDateTime.now(MarketDb.IST)): Boolean {
        val dow = now.dayOfWeek.value
        val mins = now.hour * 60 + now.minute
        return dow < 6 && mins in (9 * 60 + 15)..(15 * 60 + 30)
    }

    private var lastSyncedBucket: Int = -1

    private fun startScheduler() {
        wsFlushScheduler.scheduleAtFixedRate({
            try {
                if (wsDirty.isEmpty()) return@scheduleAtFixedRate
                val snap = JSONObject()
                val it = wsDirty.keys.toList()
                for (sym in it) {
                    val v = wsDirty.remove(sym) ?: continue
                    snap.put(sym, v)
                }
                if (snap.length() > 0) {
                    onJsEvent?.invoke("window.__onAndroidWsTicks && window.__onAndroidWsTicks(${snap});")
                }
            } catch (_: Throwable) {
            }
        }, 500, 500, TimeUnit.MILLISECONDS)

        syncRunner.submit {
            try {
                if (mode == "upstox") refreshInstrumentsIfNeeded()
                if (mode != "upstox" || isFetchEnabled()) fullSync()
            } catch (_: Throwable) {
            }
        }
        scheduler.scheduleAtFixedRate({
            try {
                val now = ZonedDateTime.now(MarketDb.IST)
                val curBucket = now.hour * 60 + (now.minute / 5) * 5
                val nxtMin = (now.minute / 5) * 5 + 5
                val nxt = now.withMinute(0).withSecond(5).withNano(0).plusMinutes(nxtMin.toLong())
                nextSyncAt = nxt.toString()
                if (marketOpen(now) && tokenError == null && (mode != "upstox" || isFetchEnabled()) && curBucket != lastSyncedBucket && now.second >= 5) {
                    lastSyncedBucket = curBucket
                    syncRunner.submit {
                        try { fullSync() } catch (_: Throwable) {}
                    }
                }
            } catch (_: Throwable) {
            }
        }, 15, 15, TimeUnit.SECONDS)
    }

    private fun sessionDate(sym: String): LocalDate {
        val c = candles[sym]
        return if (!c.isNullOrEmpty()) Instant.ofEpochSecond(c.last().ts).atZone(MarketDb.IST).toLocalDate()
        else LocalDate.now(MarketDb.IST)
    }

    private fun syncOneSymbol(sym: String, curKey: String, fetchPd: Boolean = true) {
        val prov = upstoxProvider
        try {
            val bars = if (mode == "upstox" && prov != null) {
                val raw = prov.intraday5m(curKey, fallbackIfEmpty = !marketOpen())
                if (raw.isNotEmpty()) {
                    val d = Instant.ofEpochSecond(raw.last().ts).atZone(MarketDb.IST).toLocalDate()
                    raw.filter { Instant.ofEpochSecond(it.ts).atZone(MarketDb.IST).toLocalDate() == d }
                } else raw
            } else {
                mockProvider.intraday5m(sym)
            }
            if (bars.isNotEmpty() || candles[sym].isNullOrEmpty()) {
                candles[sym] = bars
            }
        } catch (e: TokenRejectedError) {
            tokenError = e.message; lastError = e.message; return
        } catch (e: Exception) {
            lastError = "$sym: ${e.message}"
        }

        if (fetchPd && tokenError == null) {
            val today = sessionDate(sym)
            val ex = prevHl[sym]
            if (ex == null || ex.forDate != today.toString()) {
                try {
                    val daily = if (mode == "upstox" && prov != null) prov.daily(curKey, 5) else mockProvider.daily(sym)
                    for (b in daily.reversed()) {
                        val d = Instant.ofEpochSecond(b.ts).atZone(MarketDb.IST).toLocalDate()
                        if (d.isBefore(today)) {
                            prevHl[sym] = PrevHl(today.toString(), d.toString(), b.high, b.low, b.close)
                            return
                        }
                    }
                } catch (e: TokenRejectedError) {
                    tokenError = e.message; pdError = e.message
                } catch (e: Exception) {
                    pdError = "$sym: ${e.message}"
                }
            }
        }
    }

    private fun syncLtp(force: Boolean = false) {
        if (mode == "upstox" && !isFetchEnabled() && !force) return
        if (mode == "upstox" && !force && wsClient.isConnected() && livePrevClose.size >= (symbols.size * 0.8).toInt()) {
            return
        }
        val syms = symbols
        if (syms.isEmpty() || tokenError != null) return
        val prov = upstoxProvider
        try {
            if (mode == "upstox" && prov != null) {
                val (q, prevC) = prov.ltpWithPrevClose(syms.mapNotNull { keys[it] })
                ltp.putAll(q)
                livePrevClose.putAll(prevC)
            } else {
                ltp.putAll(mockProvider.ltp(syms))
            }
            lastLtpSync = MarketDb.nowIsoIst()
            lastError = null
        } catch (e: TokenRejectedError) {
            tokenError = e.message; lastError = e.message
        } catch (e: Exception) {
            lastError = "ltp: ${e.message}"
        }
    }

    private fun syncPrevDayOnly(force: Boolean = false, persist: Boolean = true) {
        if (!pdSyncRunning.compareAndSet(false, true)) return
        try {
            val prov = upstoxProvider
            val syms = symbols
            val kmap = keys
            pdTotal = syms.size
            val doneCnt = AtomicInteger(syms.count { sym -> !force && prevHl[sym]?.forDate == sessionDate(sym).toString() })
            val todo = syms.filter { s ->
                val today = sessionDate(s)
                val ex = prevHl[s]
                force || ex == null || ex.forDate != today.toString()
            }
            val tasks = todo.map { s ->
                Callable {
                    if (tokenError != null) return@Callable
                    val today = sessionDate(s)
                    val curKey = kmap[s] ?: s
                    try {
                        val daily = if (mode == "upstox" && prov != null) prov.daily(curKey, 5) else mockProvider.daily(s)
                        for (b in daily.reversed()) {
                            val d = Instant.ofEpochSecond(b.ts).atZone(MarketDb.IST).toLocalDate()
                            if (d.isBefore(today)) {
                                prevHl[s] = PrevHl(today.toString(), d.toString(), b.high, b.low, b.close)
                                pdLoaded = min(pdTotal, doneCnt.incrementAndGet())
                                return@Callable
                            }
                        }
                    } catch (e: TokenRejectedError) {
                        tokenError = e.message; pdError = e.message
                    } catch (e: Exception) {
                        pdError = "$s: ${e.message}"
                    }
                }
            }
            if (tasks.isNotEmpty()) syncWorkerPool.invokeAll(tasks)
            pdLoaded = syms.count { sym -> prevHl[sym]?.forDate == sessionDate(sym).toString() }
            if (mode == "upstox") savePrevCache()
            if (persist) bgPool.submit { persistTodaySnapshot() }
        } catch (_: Throwable) {
        } finally {
            pdSyncRunning.set(false)
        }
    }

    private fun fullSync() {
        if (mode == "upstox" && !isFetchEnabled()) return
        if (!syncRunning.compareAndSet(false, true)) return
        try {
            tokenError = null
            if (mode == "upstox") refreshInstrumentsIfNeeded()
            val syms = symbols
            val kmap = keys
            // Step 1 (<0.3s): Fast batch LTP + exact previous close so % Chg is accurate immediately
            syncLtp(force = true)
            // Step 2 (~14s): Sync 5m intraday candles first (without waiting for 218 daily() calls)
            val tasks = syms.map { s -> Callable { syncOneSymbol(s, kmap[s] ?: s, fetchPd = false) } }
            syncWorkerPool.invokeAll(tasks)
            lastCandleSync = MarketDb.nowIsoIst()
            pdTotal = syms.size
            // Step 3: Fill only missing 1-day PD High/Low for current session
            syncPrevDayOnly(force = false, persist = false)
            if (tokenError == null) bgPool.submit { persistTodaySnapshot() }
        } catch (_: Throwable) {
        } finally {
            syncRunning.set(false)
        }
    }

    @Synchronized
    private fun persistTodaySnapshot() {
        try {
            val (cs, ce) = cbWindowFromPrefs()
            val snapC = HashMap<String, List<Bar>>()
            for ((s, b) in candles) if (b.isNotEmpty()) snapC[s] = b
            if (snapC.isEmpty()) return
            val latest = db.persistSessionSnapshot(snapC, prevHl) ?: return
            AnalysisEngine.computeDayOnce(db, latest, true, cs, ce)
        } catch (_: Throwable) {
        }
    }

    // ---------- Prefs ----------
    private fun defaultPrefs(): JSONObject = JSONObject().apply {
        put("theme", "light")
        put("auto_refresh", true)
        put("fetch_enabled", true)
        put("alerts", JSONObject().apply {
            put("enabled", false); put("sound", false); put("desktop", false); put("condition", "aligned_last")
        })
        put("layers", JSONObject().apply {
            put("cb", true); put("pd", true); put("f15", true); put("vwap", true); put("ema", false); put("vol", true)
        })
        put("active_list", "all")
        put("filters", JSONObject().apply {
            put("cb", "all"); put("pd", "all"); put("f15", "all"); put("aligned", false)
        })
        put("sort_key", "cb_sort")
        put("sort_dir", -1)
        put("top_n", 5)
        put("eod_expanded", true)
        put("order_dock_open", true)
        put("pos_refresh_sec", 30)
        put("cb_start", "09:15")
        put("cb_end", "10:00")
        put("chart_prev_session", true)
        put("custom_lists", JSONObject().apply { put("Bull", JSONArray()); put("Bear", JSONArray()) })
    }

    private fun getPrefs(): JSONObject {
        val def = defaultPrefs()
        val raw = try { db.getKv("prefs")?.let { JSONObject(it) } ?: JSONObject() } catch (_: Exception) { JSONObject() }
        for (k in raw.keys()) {
            when (k) {
                "alerts", "layers", "filters" -> {
                    val subDef = def.optJSONObject(k) ?: JSONObject()
                    val subRaw = raw.optJSONObject(k) ?: JSONObject()
                    for (sk in subRaw.keys()) subDef.put(sk, subRaw.get(sk))
                    def.put(k, subDef)
                }
                else -> def.put(k, raw.get(k))
            }
        }
        def.put("top_n", if (def.optInt("top_n") == 10) 10 else 5)
        return def
    }

    private fun updatePrefs(patch: JSONObject): JSONObject {
        val cur = getPrefs()
        for (k in patch.keys()) {
            when (k) {
                "alerts", "layers", "filters" -> {
                    val sub = cur.optJSONObject(k) ?: JSONObject()
                    val pSub = patch.optJSONObject(k) ?: JSONObject()
                    for (sk in pSub.keys()) sub.put(sk, pSub.get(sk))
                    cur.put(k, sub)
                }
                "cb_start", "cb_end" -> {
                    val defMin = if (k == "cb_start") 9 * 60 + 15 else 10 * 60
                    cur.put(k, AnalysisEngine.fmtHhmm(AnalysisEngine.parseHhmm(patch.optString(k), defMin)))
                }
                else -> cur.put(k, patch.get(k))
            }
        }
        cur.put("top_n", if (cur.optInt("top_n") == 10) 10 else 5)
        db.setKv("prefs", cur.toString())
        return cur
    }

    private fun cbWindowFromPrefs(prefs: JSONObject = getPrefs()): Pair<Int, Int> {
        val s = AnalysisEngine.parseHhmm(prefs.optString("cb_start"), 9 * 60 + 15)
        val e = AnalysisEngine.parseHhmm(prefs.optString("cb_end"), 10 * 60)
        return (if (s > e) 9 * 60 + 15 else s) to e
    }

    private fun isFetchEnabled(): Boolean = getPrefs().optBoolean("fetch_enabled", true)

    private fun buildStateJson(): JSONObject {
        val sbTok = (db.getKv("upstox_sandbox_token") ?: "").trim()
        return JSONObject().apply {
            put("mode", mode)
            put("serverless", false)
            put("fetch_enabled", isFetchEnabled())
            put("has_token", !(db.getKv("upstox_token") ?: "").isBlank())
            put("has_sandbox_token", sbTok.isNotEmpty())
            put("sandbox_storage", if (sbTok.isNotEmpty()) "android_local" else "none")
            put("market_open", marketOpen())
            put("symbols_count", symbols.size)
            put("candles_loaded", symbols.count { !candles[it].isNullOrEmpty() })
            put("last_candle_sync", lastCandleSync ?: JSONObject.NULL)
            put("last_ltp_sync", lastLtpSync ?: JSONObject.NULL)
            put("next_sync_at", nextSyncAt ?: JSONObject.NULL)
            put("last_error", lastError ?: JSONObject.NULL)
            put("token_error", tokenError ?: JSONObject.NULL)
            put("pd_loaded", pdLoaded)
            put("pd_total", pdTotal)
            put("pd_error", pdError ?: JSONObject.NULL)
            put("syncing", syncRunning.get() || pdSyncRunning.get())
            put("pd_syncing", pdSyncRunning.get())
            put("has_ws_token", wsToken().isNotEmpty())
            put("ws_enabled", isWsEnabled())
            put("ws_status", wsStatus)
            put("ws_error", wsError ?: JSONObject.NULL)
        }
    }

    // ---------- Option Orders & P&L ----------
    private fun limitTriggered(side: String, curPx: Double?, limitPx: Double): Boolean {
        if (curPx == null || curPx <= 0.0 || limitPx <= 0.0) return false
        return if (side == "BUY") curPx <= limitPx else curPx >= limitPx
    }

    private fun fetchQuotesForTokens(tokens: List<String>): Map<String, Double> {
        val clean = tokens.distinct().filter { it.isNotEmpty() }
        if (clean.isEmpty()) return emptyMap()
        val prov = upstoxProvider
        return try {
            if (mode == "upstox" && prov != null && clean.any { !it.startsWith("MOCK_") }) {
                prov.quotesLtp(clean)
            } else {
                mockProvider.quotesLtp(clean)
            }
        } catch (_: Exception) {
            emptyMap()
        }
    }

    private fun enrichOrders(orders: List<JSONObject>, ltpMap: Map<String, Double>): Pair<JSONObject, List<String>> {
        val justFilled = mutableListOf<String>()
        var unrealized = 0.0
        var realized = 0.0
        var openCnt = 0
        var pendCnt = 0
        var closedCnt = 0

        for (o in orders) {
            var st = o.optString("status")
            val tok = o.optString("instrument_token")
            val curPx = ltpMap[tok]
            val ordPx = o.optDouble("order_price", 0.0)
            val qty = o.optInt("quantity", 0)
            val side = o.optString("side")

            if (st == "OPEN" && o.optString("order_type") == "LIMIT" && limitTriggered(side, curPx, ordPx)) {
                db.updateSandboxOrderStatus(o.optString("order_id"), "FILLED")
                st = "FILLED"
                o.put("status", "FILLED")
                justFilled.add(o.optString("order_id"))
            }

            when (st) {
                "FILLED", "PLACED" -> {
                    openCnt++
                    o.put("current_ltp", curPx?.let { round(it * 100) / 100 } ?: JSONObject.NULL)
                    if (curPx != null && ordPx > 0) {
                        val diff = if (side == "BUY") curPx - ordPx else ordPx - curPx
                        val pnl = round(diff * qty * 100) / 100
                        o.put("pnl", pnl)
                        unrealized += pnl
                    } else o.put("pnl", JSONObject.NULL)
                }
                "OPEN" -> {
                    pendCnt++
                    o.put("current_ltp", curPx?.let { round(it * 100) / 100 } ?: JSONObject.NULL)
                    o.put("pnl", JSONObject.NULL)
                }
                "CLOSED" -> {
                    o.put("current_ltp", if (o.isNull("exit_price")) JSONObject.NULL else o.optDouble("exit_price"))
                    if (!o.isNull("realized_pnl")) {
                        closedCnt++
                        val rpnl = round(o.optDouble("realized_pnl", 0.0) * 100) / 100
                        o.put("pnl", rpnl)
                        realized += rpnl
                    } else o.put("pnl", JSONObject.NULL)
                }
                else -> {
                    o.put("current_ltp", JSONObject.NULL); o.put("pnl", JSONObject.NULL)
                }
            }
        }

        val summary = JSONObject().apply {
            put("open_count", openCnt)
            put("pending_count", pendCnt)
            put("closed_count", closedCnt)
            put("unrealized_pnl", round(unrealized * 100) / 100)
            put("realized_pnl", round(realized * 100) / 100)
            put("total_pnl", round((realized + unrealized) * 100) / 100)
        }
        return summary to justFilled
    }

    // ---------- Router ----------
    private fun parseQuery(url: String): Pair<String, Map<String, String>> {
        val parts = url.split("?", limit = 2)
        val path = parts[0]
        val params = hashMapOf<String, String>()
        if (parts.size > 1) {
            for (kv in parts[1].split("&")) {
                val pair = kv.split("=", limit = 2)
                if (pair[0].isNotEmpty()) {
                    val k = URLDecoder.decode(pair[0], "UTF-8")
                    val v = if (pair.size > 1) URLDecoder.decode(pair[1], "UTF-8") else ""
                    params[k] = v
                }
            }
        }
        return path to params
    }

    fun handle(method: String, rawPath: String, bodyStr: String): Pair<Int, String> {
        return try {
            val (path, q) = parseQuery(rawPath)
            val body = if (bodyStr.isNotBlank()) JSONObject(bodyStr) else JSONObject()

            when {
                path == "/api/status" -> 200 to buildStateJson().apply {
                    put("prefs", getPrefs()); put("now", MarketDb.nowIsoIst())
                }.toString()

                path == "/api/prefs" && method == "GET" -> 200 to JSONObject().apply {
                    put("ok", true); put("prefs", getPrefs())
                }.toString()

                path == "/api/prefs" && method == "POST" -> {
                    val wasEnabled = isFetchEnabled()
                    val saved = updatePrefs(body)
                    val nowEnabled = saved.optBoolean("fetch_enabled", true)
                    if (!wasEnabled && nowEnabled && mode == "upstox") {
                        syncRunner.submit { fullSync() }
                    }
                    200 to JSONObject().apply {
                        put("ok", true); put("prefs", saved); put("state", buildStateJson())
                    }.toString()
                }

                path == "/api/settings/fetch" -> {
                    val enabled = body.optBoolean("enabled", true)
                    val saved = updatePrefs(JSONObject().apply { put("fetch_enabled", enabled) })
                    if (enabled && mode == "upstox") {
                        syncRunner.submit { fullSync() }
                    }
                    200 to JSONObject().apply {
                        put("ok", true)
                        put("fetch_enabled", enabled)
                        put("prefs", saved)
                        put("state", buildStateJson())
                    }.toString()
                }

                path == "/api/settings/sync_pd" -> {
                    syncRunner.submit { syncPrevDayOnly(force = true) }
                    200 to JSONObject().apply {
                        put("ok", true)
                        put("message", "Syncing 1-day previous data…")
                        put("state", buildStateJson())
                    }.toString()
                }

                path == "/api/settings/ws" -> {
                    val forget = body.optBoolean("forget", false)
                    if (forget) {
                        db.setKv("ws_token", "")
                        db.setKv("ws_enabled", "0")
                    } else {
                        if (body.has("token")) {
                            val tok = body.optString("token").trim()
                            if (tok.isNotEmpty()) db.setKv("ws_token", tok)
                        }
                        if (body.has("enabled")) {
                            val en = body.optBoolean("enabled", false)
                            if (en && wsToken().isEmpty()) {
                                return 400 to """{"ok":false,"error":"Save a WebSocket token first."}"""
                            }
                            db.setKv("ws_enabled", if (en) "1" else "0")
                        }
                    }
                    applyWsConfig()
                    200 to JSONObject().apply {
                        put("ok", true)
                        put("state", buildStateJson())
                    }.toString()
                }

                path == "/api/settings/upstox" -> {
                    val tok = body.optString("token").trim()
                    val (ok, msg) = UpstoxClient.validateToken(tok)
                    if (!ok) return 400 to JSONObject().apply { put("ok", false); put("error", msg) }.toString()
                    db.setKv("upstox_token", tok)
                    db.setKv("mode", "upstox")
                    initProvider()
                    syncRunner.submit { fullSync() }
                    200 to JSONObject().apply {
                        put("ok", true); put("message", msg); put("state", buildStateJson())
                    }.toString()
                }

                path == "/api/settings/mode" -> {
                    val m = body.optString("mode")
                    if (m !in listOf("upstox", "mock")) return 400 to """{"ok":false,"error":"Invalid mode"}"""
                    if (m == "upstox" && (db.getKv("upstox_token") ?: "").isBlank()) {
                        return 400 to """{"ok":false,"error":"Save an Upstox token first."}"""
                    }
                    db.setKv("mode", m)
                    initProvider()
                    syncRunner.submit { fullSync() }
                    200 to JSONObject().apply { put("ok", true); put("state", buildStateJson()) }.toString()
                }

                path == "/api/settings/forget" -> {
                    db.setKv("upstox_token", "")
                    db.setKv("mode", "mock")
                    initProvider()
                    syncRunner.submit { fullSync() }
                    200 to JSONObject().apply { put("ok", true); put("state", buildStateJson()) }.toString()
                }

                path == "/api/settings/sandbox" -> {
                    val forget = body.optBoolean("forget", false)
                    val tok = if (forget) "" else body.optString("token").trim()
                    if (!forget && tok.isEmpty()) return 400 to """{"ok":false,"error":"Sandbox token cannot be empty."}"""
                    db.setKv("upstox_sandbox_token", tok)
                    val st = buildStateJson()
                    200 to JSONObject().apply {
                        put("ok", true)
                        put("has_sandbox_token", st.getBoolean("has_sandbox_token"))
                        put("sandbox_storage", st.getString("sandbox_storage"))
                        put("message", if (tok.isNotEmpty()) "Sandbox token saved locally on Android device." else "Sandbox token cleared.")
                        put("state", st)
                    }.toString()
                }

                path == "/api/watchlist" -> {
                    if (mode == "mock" && candles.isEmpty() && !syncRunning.get()) fullSync()
                    if (q["live"] != "0") syncLtp()
                    val prefs = getPrefs()
                    val (cs, ce) = cbWindowFromPrefs(prefs)
                    val rows = mutableListOf<JSONObject>()
                    val nowTs = System.currentTimeMillis() / 1000L
                    for (s in symbols) {
                        val bars = candles[s] ?: emptyList()
                        val curSessDay = if (bars.isNotEmpty()) Instant.ofEpochSecond(bars.last().ts).atZone(MarketDb.IST).toLocalDate().toString() else ""
                        val rawPh = prevHl[s]
                        val ph = if (rawPh != null && (curSessDay.isEmpty() || rawPh.forDate == curSessDay)) rawPh else null
                        val px = ltp[s]
                        val livePc = livePrevClose[s]
                        val analyzed = AnalysisEngine.analyzeBars(s, bars, ph, null, px, true, cs, ce, livePc)
                        if (analyzed != null) {
                            val cbSide = if (analyzed.isNull("cb")) null else analyzed.optString("cb")
                            val pdBrk = if (analyzed.isNull("pd_break")) null else analyzed.optString("pd_break")
                            val fBrk = if (analyzed.isNull("first_break")) null else analyzed.optString("first_break")
                            val closed = bars.filter { nowTs >= it.ts + 300L }
                            val lastBarTs = closed.lastOrNull()?.ts ?: bars.lastOrNull()?.ts
                            val cbTs = if (analyzed.isNull("cb_ts")) null else analyzed.optLong("cb_ts")
                            if (curSessDay.isNotEmpty()) {
                                val peakMap = scorePeaks.getOrPut(curSessDay) { ConcurrentHashMap() }
                                val curScore = round(max(peakMap[s] ?: 0.0, analyzed.optDouble("gradual_score", 0.0)) * 100.0) / 100.0
                                peakMap[s] = curScore
                                analyzed.put("gradual_score", curScore)
                            }
                            analyzed.put("ltp", analyzed.opt("close"))
                            analyzed.put("both_up", pdBrk == "up" && fBrk == "up")
                            analyzed.put("both_down", pdBrk == "down" && fBrk == "down")
                            analyzed.put("aligned_live", cbSide != null && pdBrk == cbSide && fBrk == cbSide)
                            analyzed.put("last_bar_ts", lastBarTs ?: JSONObject.NULL)
                            analyzed.put("cb_in_last_candle", cbTs != null && lastBarTs != null && cbTs == lastBarTs)
                            analyzed.put("candles", bars.size)
                            rows.add(analyzed)
                        } else {
                            val pcVal = ph?.close ?: livePc
                            val pctVal = if (px != null && pcVal != null && pcVal > 0.0) round((px - pcVal) / pcVal * 10000.0) / 100.0 else null
                            rows.add(JSONObject().apply {
                                put("symbol", s)
                                put("ltp", px?.let { round(it * 100) / 100 } ?: JSONObject.NULL)
                                put("prev_high", ph?.let { round(it.high * 100) / 100 } ?: JSONObject.NULL)
                                put("prev_low", ph?.let { round(it.low * 100) / 100 } ?: JSONObject.NULL)
                                put("prev_close", pcVal?.let { round(it * 100) / 100 } ?: JSONObject.NULL)
                                put("chg_pct", pctVal ?: JSONObject.NULL)
                                put("cb", JSONObject.NULL); put("pd_break", JSONObject.NULL); put("first_break", JSONObject.NULL)
                                put("logic_status", "missed"); put("gradual_score", 0.0); put("candles", 0)
                            })
                        }
                    }
                    val (t10Bull, t10Bear) = AnalysisEngine.rankGradualLeaders(rows, 10)
                    200 to JSONObject().apply {
                        put("rows", JSONArray(rows))
                        put("top5_bull", JSONArray(t10Bull.take(5)))
                        put("top5_bear", JSONArray(t10Bear.take(5)))
                        put("top10_bull", JSONArray(t10Bull))
                        put("top10_bear", JSONArray(t10Bear))
                        put("state", buildStateJson())
                        put("prefs", prefs)
                        put("now", MarketDb.nowIsoIst())
                    }.toString()
                }

                path.startsWith("/api/candles/") -> {
                    val sym = URLDecoder.decode(path.removePrefix("/api/candles/"), "UTF-8").trim().uppercase()
                    val prefs = getPrefs()
                    val includePrev = when (q["prev"]) {
                        "0" -> false; "1" -> true; else -> prefs.optBoolean("chart_prev_session", true)
                    }
                    val curKey = keys[sym] ?: sym
                    if (candles[sym].isNullOrEmpty() && tokenError == null && (mode != "upstox" || isFetchEnabled())) {
                        syncOneSymbol(sym, curKey, fetchPd = !prevHl.containsKey(sym))
                    }
                    val bars = candles[sym] ?: emptyList()
                    val curSessDay = if (bars.isNotEmpty()) Instant.ofEpochSecond(bars.last().ts).atZone(MarketDb.IST).toLocalDate().toString() else ""
                    val rawPh = prevHl[sym]
                    val ph = if (rawPh != null && (curSessDay.isEmpty() || rawPh.forDate == curSessDay)) rawPh else null
                    val px = ltp[sym]
                    val livePc = livePrevClose[sym]
                    val (cs, ce) = cbWindowFromPrefs(prefs)
                    val meta = AnalysisEngine.analyzeBars(sym, bars, ph, null, px, true, cs, ce, livePc)
                    meta?.put("ltp", meta.opt("close"))
                    val sessionStartTs = bars.firstOrNull()?.ts
                    var outBars = bars
                    if (includePrev && bars.isNotEmpty()) {
                        val curDay = Instant.ofEpochSecond(bars.last().ts).atZone(MarketDb.IST).toLocalDate().toString()
                        var prevBars = db.loadPrevSessionBars(sym, curDay)
                        if (prevBars.isEmpty() && mode == "upstox" && isFetchEnabled() && upstoxProvider != null) {
                            try {
                                val daily = upstoxProvider!!.daily(curKey, 7)
                                if (daily.isNotEmpty()) db.storeBars(sym, emptyList(), daily)
                            } catch (_: Exception) {}
                            prevBars = db.loadPrevSessionBars(sym, curDay)
                        }
                        if (prevBars.isNotEmpty()) {
                            val seen = bars.map { it.ts }.toHashSet()
                            outBars = prevBars.filter { it.ts !in seen } + bars
                        }
                    }
                    200 to JSONObject().apply {
                        put("symbol", sym)
                        put("instrument_key", curKey)
                        put("candles", JSONArray(outBars.map { it.toJsonArray() }))
                        put("meta", meta ?: JSONObject.NULL)
                        put("session_start_ts", sessionStartTs ?: JSONObject.NULL)
                        put("include_prev", includePrev)
                    }.toString()
                }

                path == "/api/keys" -> {
                    val km = JSONObject()
                    for ((k, v) in keys) km.put(k, v)
                    200 to JSONObject().apply { put("ok", true); put("keys", km) }.toString()
                }

                path == "/api/refresh" -> {
                    if (mode == "upstox" && !isFetchEnabled()) {
                        200 to JSONObject().apply {
                            put("ok", true); put("paused", true); put("skipped", "fetch_paused"); put("state", buildStateJson())
                        }.toString()
                    } else {
                        syncRunner.submit { fullSync() }
                        200 to JSONObject().apply { put("ok", true); put("state", buildStateJson()) }.toString()
                    }
                }

                path == "/api/options/contracts" -> {
                    val sym = (q["symbol"] ?: "").trim().uppercase()
                    if (sym.isEmpty()) return 400 to """{"ok":false,"error":"symbol is required"}"""
                    val force = q["force"] == "1"
                    val nowMs = System.currentTimeMillis()
                    if (!force) {
                        val c = optCache[sym]
                        if (c != null && (nowMs - c.first) < 12000L) {
                            val copy = JSONObject(c.second.toString())
                            copy.put("has_sandbox_token", !(db.getKv("upstox_sandbox_token") ?: "").isBlank())
                            copy.put("mode", mode)
                            return 200 to copy.toString()
                        }
                    }
                    val spot = ltp[sym] ?: candles[sym]?.lastOrNull()?.close
                    val prov = upstoxProvider
                    val data = if (mode == "upstox" && prov != null && keys[sym] != null) {
                        prov.optionChainTwoExpiries(db, keys[sym]!!, sym, spot, 5)
                    } else {
                        mockProvider.optionChainTwoExpiries(sym, spot, 5)
                    }
                    optCache[sym] = nowMs to data
                    val copy = JSONObject(data.toString())
                    copy.put("has_sandbox_token", !(db.getKv("upstox_sandbox_token") ?: "").isBlank())
                    copy.put("mode", mode)
                    200 to copy.toString()
                }

                path == "/api/sandbox/orders" -> {
                    val orders = db.listSandboxOrders(100)
                    val live = q["live"] != "0"
                    val tokens = if (live) orders.filter {
                        it.optString("status") in listOf("OPEN", "FILLED", "PLACED")
                    }.map { it.optString("instrument_token") } else emptyList()
                    val (summary, _) = enrichOrders(orders, fetchQuotesForTokens(tokens))
                    val st = buildStateJson()
                    200 to JSONObject().apply {
                        put("orders", JSONArray(orders))
                        put("summary", summary)
                        put("has_sandbox_token", st.getBoolean("has_sandbox_token"))
                        put("mode", mode)
                    }.toString()
                }

                path == "/api/sandbox/positions/ltp" -> {
                    val orders = db.listSandboxOrders(100)
                    val active = orders.filter { it.optString("status") in listOf("OPEN", "FILLED", "PLACED") }
                    val ltpMap = fetchQuotesForTokens(active.map { it.optString("instrument_token") })
                    val (summary, justFilled) = enrichOrders(orders, ltpMap)
                    val pos = JSONObject()
                    for (o in active) {
                        pos.put(o.optString("order_id"), JSONObject().apply {
                            put("status", o.optString("status"))
                            put("current_ltp", o.opt("current_ltp"))
                            put("pnl", o.opt("pnl"))
                        })
                    }
                    200 to JSONObject().apply {
                        put("positions", pos)
                        put("just_filled", JSONArray(justFilled))
                        put("summary", summary)
                        put("active_count", active.size)
                        put("updated_at", MarketDb.nowIsoIst().substring(11, 19))
                    }.toString()
                }

                path == "/api/sandbox/order" -> {
                    val sym = body.optString("symbol").trim().uppercase()
                    val tok = body.optString("instrument_token").trim()
                    val tsym = body.optString("trading_symbol").ifEmpty { tok }.trim()
                    val expiry = body.optString("expiry").trim()
                    val strike = body.optDouble("strike", 0.0)
                    val optType = body.optString("option_type", "CE").trim().uppercase()
                    val side = body.optString("side", "BUY").trim().uppercase()
                    val lots = max(1, body.optInt("lots", 1))
                    val lotSz = max(1, body.optInt("lot_size", 1))
                    val qty = lots * lotSz
                    val product = body.optString("product", "I").trim().uppercase()
                    val orderType = body.optString("order_type", "MARKET").trim().uppercase()
                    val limPx = body.optDouble("price", 0.0)
                    val refLtp = body.optDouble("ltp", 0.0)
                    if (tok.isEmpty() || side !in listOf("BUY", "SELL")) {
                        return 400 to """{"ok":false,"error":"Select a valid option contract and side."}"""
                    }
                    if (orderType == "LIMIT" && limPx <= 0.0) {
                        return 400 to """{"ok":false,"error":"Enter a valid positive limit price."}"""
                    }
                    val livePx = fetchQuotesForTokens(listOf(tok))[tok] ?: refLtp
                    var orderPx = if (orderType == "MARKET") (if (livePx > 0) livePx else refLtp) else limPx
                    var initSt = if (orderType == "MARKET" || limitTriggered(side, livePx, limPx)) "FILLED" else "OPEN"

                    val useReal = mode == "upstox" && upstoxProvider != null && !tok.startsWith("MOCK_")
                    val oid: String
                    val ordMode: String
                    if (useReal) {
                        val sbTok = (db.getKv("upstox_sandbox_token") ?: "").trim()
                        if (sbTok.isEmpty()) return 400 to """{"ok":false,"error":"Save Upstox Sandbox Token in Setup first."}"""
                        val res = upstoxProvider!!.placeSandboxOrder(sbTok, tok, side, qty, product, orderType, limPx, "cb-opt")
                        oid = res.optString("order_id").ifEmpty { "SB-${System.currentTimeMillis()}" }
                        val det = upstoxProvider!!.sandboxOrderDetails(sbTok, oid)
                        if (det != null) {
                            val sr = det.optString("status").lowercase()
                            if ("complete" in sr || "fill" in sr) initSt = "FILLED"
                            else if ("open" in sr || "pending" in sr) initSt = "OPEN"
                            val avg = det.optDouble("average_price", 0.0)
                            if (avg > 0) orderPx = avg
                        }
                        ordMode = "upstox_sandbox"
                    } else {
                        oid = "MOCK-${System.currentTimeMillis()}"
                        ordMode = "mock_sandbox"
                    }
                    val saved = db.recordSandboxOrder(JSONObject().apply {
                        put("order_id", oid); put("mode", ordMode); put("underlying", sym)
                        put("trading_symbol", tsym); put("instrument_token", tok); put("expiry", expiry)
                        put("strike", strike); put("option_type", optType); put("side", side)
                        put("lots", lots); put("lot_size", lotSz); put("quantity", qty)
                        put("product", product); put("order_type", orderType); put("order_price", orderPx)
                        put("status", initSt); put("tag", "cb-opt")
                    })
                    200 to JSONObject().apply { put("ok", true); put("order", saved) }.toString()
                }

                path == "/api/sandbox/order/cancel" -> {
                    val oid = body.optString("order_id").trim()
                    val ex = db.getSandboxOrder(oid) ?: return 404 to """{"ok":false,"error":"Order not found"}"""
                    if (ex.optString("mode") == "upstox_sandbox" && upstoxProvider != null) {
                        val sbTok = (db.getKv("upstox_sandbox_token") ?: "").trim()
                        upstoxProvider!!.cancelSandboxOrder(sbTok, ex.optString("order_id"))
                    }
                    val upd = db.updateSandboxOrderStatus(oid, "CANCELLED")
                    200 to JSONObject().apply { put("ok", true); put("order", upd) }.toString()
                }

                path == "/api/sandbox/order/squareoff" -> {
                    val oid = body.optString("order_id").trim()
                    val ex = db.getSandboxOrder(oid) ?: return 404 to """{"ok":false,"error":"Order not found"}"""
                    if (ex.optString("status") !in listOf("FILLED", "PLACED")) {
                        return 400 to """{"ok":false,"error":"Cannot exit order with current status."}"""
                    }
                    val tok = ex.optString("instrument_token")
                    val exitSide = if (ex.optString("side") == "BUY") "SELL" else "BUY"
                    val exitPx = fetchQuotesForTokens(listOf(tok))[tok] ?: ex.optDouble("order_price")
                    val exitId = if (ex.optString("mode") == "upstox_sandbox" && upstoxProvider != null && !tok.startsWith("MOCK_")) {
                        val sbTok = (db.getKv("upstox_sandbox_token") ?: "").trim()
                        upstoxProvider!!.placeSandboxOrder(sbTok, tok, exitSide, ex.optInt("quantity"), ex.optString("product"), "MARKET", 0.0, "sqoff")
                            .optString("order_id").ifEmpty { "SBX-${System.currentTimeMillis()}" }
                    } else "MOCK-SQ-${System.currentTimeMillis()}"
                    val diff = if (ex.optString("side") == "BUY") exitPx - ex.optDouble("order_price") else ex.optDouble("order_price") - exitPx
                    val realized = round(diff * ex.optInt("quantity") * 100) / 100
                    db.updateSandboxOrderStatus(oid, "CLOSED", exitPrice = exitPx, realizedPnl = realized)
                    val exitOrd = db.recordSandboxOrder(JSONObject().apply {
                        put("order_id", exitId); put("mode", ex.optString("mode")); put("underlying", ex.optString("underlying"))
                        put("trading_symbol", ex.optString("trading_symbol")); put("instrument_token", tok)
                        put("expiry", ex.optString("expiry")); put("strike", ex.optDouble("strike"))
                        put("option_type", ex.optString("option_type")); put("side", exitSide)
                        put("lots", ex.optInt("lots")); put("lot_size", ex.optInt("lot_size"))
                        put("quantity", ex.optInt("quantity")); put("product", ex.optString("product"))
                        put("order_type", "MARKET"); put("order_price", exitPx); put("status", "CLOSED"); put("tag", "sqoff")
                    })
                    200 to JSONObject().apply {
                        put("ok", true); put("exit_order", exitOrd); put("realized_pnl", realized); put("exit_price", round(exitPx * 100) / 100)
                    }.toString()
                }

                path == "/api/history/dates" -> {
                    persistTodaySnapshot()
                    var dates = db.listDates()
                    if (dates.isEmpty() && mode == "mock") {
                        seedMockHistory(symbols, 5)
                        dates = db.listDates()
                    }
                    200 to JSONObject().apply {
                        put("dates", JSONArray(dates))
                        put("has_data", dates.isNotEmpty())
                        put("today", LocalDate.now(MarketDb.IST).toString())
                        put("mode", mode)
                        put("prefs", getPrefs())
                    }.toString()
                }

                path == "/api/history/eod" -> {
                    val day = (q["date"] ?: "").trim().ifEmpty { db.listDates().firstOrNull() ?: "" }
                    if (day.isEmpty()) return 404 to """{"error":"No historical dates saved yet. Tap Sync."}"""
                    val (cs, ce) = cbWindowFromPrefs()
                    val data = AnalysisEngine.getEodDay(db, day, cs, ce) ?: return 404 to """{"error":"No data for $day"}"""
                    200 to data.toString()
                }

                path == "/api/history/replay" -> {
                    val day = (q["date"] ?: q["day"] ?: "").trim().ifEmpty { db.listDates().firstOrNull() ?: "" }
                    val minute = (q["m"] ?: q["minute"] ?: "45").toIntOrNull() ?: 45
                    if (day.isEmpty()) return 404 to """{"error":"No historical dates saved yet."}"""
                    val (cs, ce) = cbWindowFromPrefs()
                    val frame = AnalysisEngine.replayFrame(db, day, minute, cs, ce) ?: return 404 to """{"error":"No data for $day"}"""
                    200 to frame.toString()
                }

                path == "/api/history/candles" -> {
                    val day = (q["date"] ?: q["day"] ?: "").trim()
                    val sym = (q["sym"] ?: q["symbol"] ?: "").trim().uppercase()
                    val cutoff = (q["m"] ?: q["minute"] ?: q["cutoff"])?.toIntOrNull()
                    if (day.isEmpty() || sym.isEmpty()) return 400 to """{"error":"date and sym are required"}"""
                    val prefs = getPrefs()
                    val includePrev = when (q["prev"]) {
                        "0" -> false; "1" -> true; else -> prefs.optBoolean("chart_prev_session", true)
                    }
                    val (cs, ce) = cbWindowFromPrefs(prefs)
                    200 to AnalysisEngine.getStockHistoryCandles(db, day, sym, cutoff, cs, ce, includePrev).toString()
                }

                path == "/api/history/sync" -> {
                    if (!histSyncRunning.compareAndSet(false, true)) {
                        return 200 to JSONObject().apply {
                            put("ok", true); put("skipped", "already_syncing"); put("days", JSONArray(db.listDates()))
                        }.toString()
                    }
                    try {
                        val days = max(1, min(30, body.optInt("days", 10)))
                        val prov = upstoxProvider
                        if (mode == "mock" || prov == null) {
                            seedMockHistory(symbols, min(days, 5))
                        } else {
                            val syms = symbols
                            val kmap = keys
                            val tasks = syms.map { s ->
                                Callable {
                                    val ik = kmap[s] ?: return@Callable false
                                    try {
                                        val b5 = prov.intraday5m(ik, fallbackIfEmpty = !marketOpen())
                                        val b1 = prov.daily(ik, days)
                                        db.storeBars(s, b5, b1)
                                        true
                                    } catch (_: Exception) { false }
                                }
                            }
                            syncWorkerPool.invokeAll(tasks)
                        }
                        val allDays = db.listDates()
                        val (cs, ce) = cbWindowFromPrefs()
                        for (d in allDays) AnalysisEngine.computeDayOnce(db, d, false, cs, ce)
                        200 to JSONObject().apply {
                            put("ok", true)
                            put("source", mode)
                            put("symbols_synced", symbols.size)
                            put("failed", 0)
                            put("days", JSONArray(allDays))
                            put("done", true)
                        }.toString()
                    } finally {
                        histSyncRunning.set(false)
                    }
                }

                else -> 404 to """{"ok":false,"error":"Unknown local endpoint: $path"}"""
            }
        } catch (e: Throwable) {
            500 to JSONObject().apply { put("ok", false); put("error", e.message ?: e.javaClass.simpleName) }.toString()
        }
    }

    private fun seedMockHistory(syms: List<String>, numDays: Int) {
        val today = LocalDate.now(MarketDb.IST)
        val dates = mutableListOf<LocalDate>()
        var d = today.minusDays(1)
        while (dates.size < numDays) {
            if (d.dayOfWeek.value < 6) dates.add(d)
            d = d.minusDays(1)
        }
        dates.reverse()
        val (cs, ce) = cbWindowFromPrefs()
        for (sym in syms.take(40)) {
            val base = 300.0 + abs(sym.hashCode() % 1800)
            for (day in dates) {
                val b1 = Bar(day.minusDays(1).atTime(9, 15).atZone(MarketDb.IST).toEpochSecond(), base, base * 1.006, base * 0.994, base, 900000.0)
                val b5 = mutableListOf<Bar>()
                var t = day.atTime(9, 15).atZone(MarketDb.IST)
                var px = base
                val drift = if (sym.hashCode() % 2 == 0) 0.0005 else -0.0005
                repeat(75) { idx ->
                    val o = px
                    val c = max(5.0, o * (1.0 + (if (idx > 6) drift else 0.0)))
                    b5.add(Bar(t.toEpochSecond(), round(o * 100) / 100, round(max(o, c) * 100.1) / 100, round(min(o, c) * 99.9) / 100, round(c * 100) / 100, 25000.0))
                    px = c
                    t = t.plusMinutes(5)
                }
                db.storeBars(sym, b5, listOf(b1))
            }
        }
        for (day in dates) AnalysisEngine.computeDayOnce(db, day.toString(), true, cs, ce)
    }
}
