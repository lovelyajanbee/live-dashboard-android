package com.livedashboard.app

import android.util.JsonReader
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import org.json.JSONArray
import org.json.JSONObject
import java.io.InputStreamReader
import java.net.URLEncoder
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.time.LocalDate
import java.time.ZonedDateTime
import java.time.format.DateTimeFormatter
import java.util.concurrent.TimeUnit
import java.util.zip.GZIPInputStream
import kotlin.math.abs
import kotlin.math.max
import kotlin.math.min
import kotlin.math.round
import kotlin.random.Random

class TokenRejectedError(message: String) : RuntimeException(message)

class UpstoxClient(private val token: String, ratePerSec: Double = 8.0) {
    companion object {
        const val UPSTOX_BASE = "https://api.upstox.com"
        const val UPSTOX_SANDBOX_BASE = "https://api-sandbox.upstox.com"
        const val INSTRUMENTS_URL = "https://assets.upstox.com/market-quote/instruments/exchange/NSE.json.gz"

        private val http = OkHttpClient.Builder()
            .connectTimeout(15, TimeUnit.SECONDS)
            .readTimeout(25, TimeUnit.SECONDS)
            .build()

        fun parseTs(iso: String): Long = ZonedDateTime.parse(iso).toEpochSecond()

        fun validateToken(token: String): Pair<Boolean, String> {
            val tok = token.trim()
            if (tok.isEmpty()) return false to "Token cannot be empty."
            return try {
                val req = Request.Builder()
                    .url("$UPSTOX_BASE/v3/market-quote/ltp?instrument_key=NSE_INDEX%7CNifty%2050")
                    .header("Authorization", "Bearer $tok")
                    .header("Accept", "application/json")
                    .build()
                http.newCall(req).execute().use { r ->
                    if (r.code == 401 || r.code == 403) {
                        return false to "Upstox rejected the token (HTTP ${r.code})."
                    }
                    if (!r.isSuccessful) return false to "Upstox returned HTTP ${r.code}."
                    val body = JSONObject(r.body?.string() ?: "{}")
                    val data = body.optJSONObject("data")
                    if (data == null || data.length() == 0) {
                        false to "Upstox accepted token but returned no quote data."
                    } else {
                        true to "Connected to Upstox."
                    }
                }
            } catch (e: Exception) {
                false to "Could not reach Upstox (${e.javaClass.simpleName})."
            }
        }
    }

    private val gapMs = (1000.0 / max(1.0, ratePerSec)).toLong()
    private var nextAllowedMs = 0L
    private val rlLock = Any()
    @Volatile var keyToSymbol: Map<String, String> = emptyMap()

    private fun throttle() {
        var wait = 0L
        synchronized(rlLock) {
            val now = System.currentTimeMillis()
            wait = nextAllowedMs - now
            nextAllowedMs = max(now, nextAllowedMs) + gapMs
        }
        if (wait > 0) Thread.sleep(wait)
    }

    private class NonRetryableHttpException(message: String) : RuntimeException(message)

    private fun getJson(pathAndQuery: String): JSONObject {
        var lastErr: Exception? = null
        for (attempt in 0 until 4) {
            throttle()
            try {
                val req = Request.Builder()
                    .url(UPSTOX_BASE + pathAndQuery)
                    .header("Authorization", "Bearer ${token.trim()}")
                    .header("Accept", "application/json")
                    .build()
                http.newCall(req).execute().use { r ->
                    if (r.code == 429) {
                        lastErr = RuntimeException("Rate limited (429)")
                        Thread.sleep(1500L * (attempt + 1))
                        return@use
                    }
                    if (r.code == 401 || r.code == 403) {
                        throw TokenRejectedError("Upstox token rejected (${r.code}). Update token in Setup.")
                    }
                    val txt = r.body?.string() ?: "{}"
                    if (r.code in 400..499) {
                        throw NonRetryableHttpException("HTTP ${r.code}: ${txt.take(160)}")
                    }
                    if (!r.isSuccessful) throw RuntimeException("HTTP ${r.code}: ${txt.take(160)}")
                    return JSONObject(txt)
                }
            } catch (e: TokenRejectedError) {
                throw e
            } catch (e: NonRetryableHttpException) {
                throw RuntimeException(e.message)
            } catch (e: Exception) {
                lastErr = e
                Thread.sleep(800L * (attempt + 1))
            }
        }
        throw RuntimeException("Failed after retries: ${lastErr?.message}")
    }

    fun loadCachedInstruments(db: MarketDb, fnoSymbols: List<String>): Triple<Map<String, String>, List<String>, Boolean> {
        val nowSec = System.currentTimeMillis() / 1000L
        val cachedTs = db.getKv("inst_ts")?.toLongOrNull() ?: 0L
        val eqJsonStr = db.getKv("inst_eq")
        val needsRefresh = eqJsonStr.isNullOrBlank() || (nowSec - cachedTs) > 86400L
        if (eqJsonStr.isNullOrBlank()) return Triple(emptyMap(), fnoSymbols, true)
        return try {
            val mp = JSONObject(eqJsonStr)
            val out = linkedMapOf<String, String>()
            val missing = mutableListOf<String>()
            for (s in fnoSymbols) {
                val ik = mp.optString(s)
                if (ik.isNotEmpty()) out[s] = ik else missing.add(s)
            }
            keyToSymbol = out.entries.associate { (k, v) -> v to k }
            Triple(out, missing, needsRefresh)
        } catch (_: Exception) {
            Triple(emptyMap(), fnoSymbols, true)
        }
    }

    fun loadInstruments(db: MarketDb, fnoSymbols: List<String>): Pair<Map<String, String>, List<String>> {
        val nowSec = System.currentTimeMillis() / 1000L
        val cachedTs = db.getKv("inst_ts")?.toLongOrNull() ?: 0L
        var eqJsonStr = db.getKv("inst_eq")
        val symSet = fnoSymbols.map { it.uppercase() }.toHashSet()

        if (eqJsonStr == null || (nowSec - cachedTs) > 86400L) {
            try {
                val eqMap = JSONObject()
                val foMap = JSONObject()
                val req = Request.Builder().url(INSTRUMENTS_URL).build()
                val gzClient = http.newBuilder().readTimeout(60, TimeUnit.SECONDS).build()
                gzClient.newCall(req).execute().use { r ->
                    if (!r.isSuccessful) throw RuntimeException("Instrument download failed HTTP ${r.code}")
                    val stream = r.body?.byteStream() ?: throw RuntimeException("Empty instrument stream")
                    GZIPInputStream(stream).use { gz ->
                        JsonReader(InputStreamReader(gz, StandardCharsets.UTF_8)).use { reader ->
                            reader.beginArray()
                            while (reader.hasNext()) {
                                var seg = ""; var itype = ""; var tsym = ""; var ik = ""
                                var und = ""; var expStr = ""; var expNum = 0L
                                var strike = 0.0; var lot = 1
                                reader.beginObject()
                                while (reader.hasNext()) {
                                    when (reader.nextName()) {
                                        "segment" -> seg = nextStr(reader)
                                        "instrument_type" -> itype = nextStr(reader)
                                        "trading_symbol" -> tsym = nextStr(reader)
                                        "instrument_key" -> ik = nextStr(reader)
                                        "asset_symbol", "underlying_symbol" -> {
                                            val v = nextStr(reader)
                                            if (v.isNotEmpty()) und = v.uppercase()
                                        }
                                        "expiry" -> {
                                            when (reader.peek()) {
                                                android.util.JsonToken.NUMBER -> expNum = reader.nextLong()
                                                android.util.JsonToken.NULL -> reader.nextNull()
                                                else -> expStr = nextStr(reader)
                                            }
                                        }
                                        "strike_price" -> {
                                            if (reader.peek() == android.util.JsonToken.NULL) reader.nextNull()
                                            else strike = reader.nextDouble()
                                        }
                                        "lot_size", "minimum_lot" -> {
                                            if (reader.peek() == android.util.JsonToken.NULL) reader.nextNull()
                                            else {
                                                val v = reader.nextInt()
                                                if (v > lot) lot = v
                                            }
                                        }
                                        else -> reader.skipValue()
                                    }
                                }
                                reader.endObject()
                                if (seg == "NSE_EQ" && itype == "EQ" && tsym.isNotEmpty() && ik.isNotEmpty()) {
                                    eqMap.put(tsym.uppercase(), ik)
                                } else if (seg == "NSE_FO" && (itype == "CE" || itype == "PE") && ik.isNotEmpty() && (symSet.isEmpty() || und in symSet)) {
                                    val exp = if (expNum > 100_000_000_000L) {
                                        Instant.ofEpochMilli(expNum).atZone(MarketDb.IST).toLocalDate().toString()
                                    } else expStr.take(10)
                                    val bucket = foMap.optJSONObject(und) ?: JSONObject().also { foMap.put(und, it) }
                                    bucket.put(ik, JSONObject().apply {
                                        put("instrument_key", ik)
                                        put("trading_symbol", tsym)
                                        put("expiry", exp)
                                        put("strike_price", strike)
                                        put("instrument_type", itype)
                                        put("lot_size", lot)
                                    })
                                }
                            }
                            reader.endArray()
                        }
                    }
                }
                if (eqMap.length() > 0) {
                    eqJsonStr = eqMap.toString()
                    db.setKv("inst_eq", eqJsonStr)
                    db.setKv("inst_fo", foMap.toString())
                    db.setKv("inst_ts", nowSec.toString())
                }
            } catch (e: Exception) {
                if (eqJsonStr.isNullOrBlank()) throw e
            }
        }

        val mp = JSONObject(eqJsonStr)
        val out = linkedMapOf<String, String>()
        val missing = mutableListOf<String>()
        for (s in fnoSymbols) {
            val ik = mp.optString(s)
            if (ik.isNotEmpty()) out[s] = ik else missing.add(s)
        }
        keyToSymbol = out.entries.associate { (k, v) -> v to k }
        return out to missing
    }

    private fun nextStr(r: JsonReader): String {
        if (r.peek() == android.util.JsonToken.NULL) { r.nextNull(); return "" }
        return r.nextString() ?: ""
    }

    private fun parseCandles(arr: JSONArray?): List<Bar> {
        if (arr == null) return emptyList()
        val list = ArrayList<Bar>(arr.length())
        for (i in 0 until arr.length()) {
            val c = arr.optJSONArray(i) ?: continue
            list.add(Bar(parseTs(c.getString(0)), c.getDouble(1), c.getDouble(2), c.getDouble(3), c.getDouble(4), c.getDouble(5)))
        }
        list.sortBy { it.ts }
        return list
    }

    fun intraday5m(key: String, fallbackIfEmpty: Boolean = false): List<Bar> {
        val enc = URLEncoder.encode(key, "UTF-8").replace("+", "%20")
        val j = getJson("/v3/historical-candle/intraday/$enc/minutes/5")
        val raw = parseCandles(j.optJSONObject("data")?.optJSONArray("candles"))
        if (raw.isNotEmpty() || !fallbackIfEmpty) return raw
        val today = LocalDate.now(MarketDb.IST)
        val frm = today.minusDays(7)
        val jh = getJson("/v3/historical-candle/$enc/minutes/5/$today/$frm")
        val hist = parseCandles(jh.optJSONObject("data")?.optJSONArray("candles"))
        if (hist.isEmpty()) return hist
        val latestDate = Instant.ofEpochSecond(hist.last().ts).atZone(MarketDb.IST).toLocalDate()
        return hist.filter { Instant.ofEpochSecond(it.ts).atZone(MarketDb.IST).toLocalDate() == latestDate }
    }

    fun daily(key: String, days: Int = 12): List<Bar> {
        val today = LocalDate.now(MarketDb.IST)
        val yest = today.minusDays(1)
        val enc = URLEncoder.encode(key, "UTF-8").replace("+", "%20")
        val paths = listOf(
            "/v3/historical-candle/$enc/days/1/$yest/${yest.minusDays(days.toLong())}",
            "/v2/historical-candle/$enc/day/$yest/${yest.minusDays(days.toLong())}",
            "/v3/historical-candle/$enc/days/1/$today/${today.minusDays(days.toLong())}"
        )
        for (p in paths) {
            try {
                val j = getJson(p)
                val bars = parseCandles(j.optJSONObject("data")?.optJSONArray("candles"))
                if (bars.isNotEmpty()) return bars
            } catch (e: TokenRejectedError) {
                throw e
            } catch (_: Exception) {
            }
        }
        return emptyList()
    }

    fun ltp(keys: List<String>): Map<String, Double> = ltpWithPrevClose(keys).first

    fun ltpWithPrevClose(keys: List<String>): Pair<Map<String, Double>, Map<String, Double>> {
        val ltpOut = hashMapOf<String, Double>()
        val prevOut = hashMapOf<String, Double>()
        for (chunk in keys.chunked(400)) {
            val param = URLEncoder.encode(chunk.joinToString(","), "UTF-8")
            val j = try {
                getJson("/v2/market-quote/quotes?instrument_key=$param")
            } catch (e: TokenRejectedError) {
                throw e
            } catch (_: Exception) {
                try {
                    getJson("/v3/market-quote/ohlc?instrument_key=$param&interval=1d")
                } catch (e2: TokenRejectedError) {
                    throw e2
                } catch (_: Exception) {
                    getJson("/v2/market-quote/ltp?instrument_key=$param")
                }
            }
            val data = j.optJSONObject("data") ?: continue
            for (k in data.keys()) {
                val v = data.optJSONObject(k) ?: continue
                val ik = v.optString("instrument_token")
                val sym = keyToSymbol[ik] ?: continue
                if (v.has("last_price") && !v.isNull("last_price")) {
                    val lastPx = v.getDouble("last_price")
                    ltpOut[sym] = lastPx
                    if (v.has("net_change") && !v.isNull("net_change")) {
                        val netChg = v.optDouble("net_change", Double.NaN)
                        if (!netChg.isNaN() && lastPx - netChg > 0.0) {
                            prevOut[sym] = round((lastPx - netChg) * 100.0) / 100.0
                        }
                    } else {
                        val prevOhlc = v.optJSONObject("prev_ohlc")
                        val prevC = prevOhlc?.optDouble("close", Double.NaN) ?: Double.NaN
                        if (!prevC.isNaN() && prevC > 0.0) {
                            prevOut[sym] = round(prevC * 100.0) / 100.0
                        }
                    }
                }
            }
        }
        return ltpOut to prevOut
    }

    fun quotesLtp(instKeys: List<String>): Map<String, Double> {
        val keys = instKeys.distinct().filter { it.isNotEmpty() && !it.startsWith("MOCK_") }
        val out = hashMapOf<String, Double>()
        for (chunk in keys.chunked(200)) {
            val param = URLEncoder.encode(chunk.joinToString(","), "UTF-8")
            val j = try {
                getJson("/v3/market-quote/ohlc?instrument_key=$param&interval=1d")
            } catch (e: TokenRejectedError) {
                throw e
            } catch (_: Exception) {
                getJson("/v2/market-quote/ltp?instrument_key=$param")
            }
            val data = j.optJSONObject("data") ?: continue
            for (k in data.keys()) {
                val v = data.optJSONObject(k) ?: continue
                val ik = v.optString("instrument_token").ifEmpty { k }
                if (ik.isNotEmpty() && v.has("last_price") && !v.isNull("last_price")) {
                    out[ik] = v.getDouble("last_price")
                }
            }
        }
        return out
    }

    fun optionChainTwoExpiries(db: MarketDb, underlyingKey: String, symbol: String, spotPx: Double?, window: Int = 5): JSONObject {
        val todayStr = LocalDate.now(MarketDb.IST).toString()
        val contractByKey = hashMapOf<String, JSONObject>()
        val expiriesSet = sortedSetOf<String>()
        val encKey = URLEncoder.encode(underlyingKey, "UTF-8").replace("+", "%20")

        try {
            val resC = getJson("/v2/option/contract?instrument_key=$encKey")
            val arr = resC.optJSONArray("data") ?: JSONArray()
            for (i in 0 until arr.length()) {
                val c = arr.optJSONObject(i) ?: continue
                val ik = c.optString("instrument_key")
                val exp = c.optString("expiry").take(10)
                if (ik.isEmpty() || exp < todayStr) continue
                expiriesSet.add(exp)
                contractByKey[ik] = JSONObject().apply {
                    put("instrument_key", ik)
                    put("trading_symbol", c.optString("trading_symbol"))
                    put("expiry", exp)
                    put("strike_price", c.optDouble("strike_price", 0.0))
                    put("instrument_type", c.optString("instrument_type"))
                    put("lot_size", max(1, c.optInt("lot_size", c.optInt("minimum_lot", 1))))
                }
            }
        } catch (e: TokenRejectedError) {
            throw e
        } catch (_: Exception) {
        }

        if (contractByKey.isEmpty()) {
            val foAll = db.getKv("inst_fo")?.let { JSONObject(it) }
            val symFo = foAll?.optJSONObject(symbol.uppercase())
            if (symFo != null) {
                for (ik in symFo.keys()) {
                    val info = symFo.optJSONObject(ik) ?: continue
                    val exp = info.optString("expiry").take(10)
                    if (exp >= todayStr) {
                        expiriesSet.add(exp)
                        contractByKey[ik] = info
                    }
                }
            }
        }

        val expiries = expiriesSet.take(2)
        val rows = JSONArray()
        var resolvedSpot = spotPx

        for (exp in expiries) {
            val chainArr = try {
                getJson("/v2/option/chain?instrument_key=$encKey&expiry_date=$exp").optJSONArray("data") ?: JSONArray()
            } catch (e: TokenRejectedError) {
                throw e
            } catch (_: Exception) {
                JSONArray()
            }
            if (chainArr.length() == 0) continue

            val items = (0 until chainArr.length()).mapNotNull { chainArr.optJSONObject(it) }
                .sortedBy { it.optDouble("strike_price", 0.0) }
            if (resolvedSpot == null) {
                resolvedSpot = items.firstOrNull { it.optDouble("underlying_spot_price", 0.0) > 0.0 }
                    ?.optDouble("underlying_spot_price")
            }
            val atmIdx = if (resolvedSpot != null) {
                items.indices.minByOrNull { abs(items[it].optDouble("strike_price", 0.0) - resolvedSpot!!) } ?: (items.size / 2)
            } else items.size / 2

            val startIdx = max(0, atmIdx - window)
            val endIdx = minOf(items.size, atmIdx + window + 1)
            for (i in startIdx until endIdx) {
                val it = items[i]
                val strike = it.optDouble("strike_price", 0.0)
                val stLbl = if (strike % 1.0 == 0.0) strike.toInt().toString() else strike.toString()
                val ceRaw = it.optJSONObject("call_options")
                val peRaw = it.optJSONObject("put_options")
                val ceIk = ceRaw?.optString("instrument_key") ?: ""
                val peIk = peRaw?.optString("instrument_key") ?: ""
                val ceMeta = contractByKey[ceIk]
                val peMeta = contractByKey[peIk]
                val lot = max(1, ceMeta?.optInt("lot_size") ?: peMeta?.optInt("lot_size") ?: 1)

                fun buildOpt(raw: JSONObject?, ik: String, meta: JSONObject?, side: String): JSONObject? {
                    if (ik.isEmpty()) return null
                    val md = raw?.optJSONObject("market_data")
                    return JSONObject().apply {
                        put("instrument_key", ik)
                        put("trading_symbol", meta?.optString("trading_symbol")?.ifEmpty { "${symbol.uppercase()} $exp $stLbl $side" }
                            ?: "${symbol.uppercase()} $exp $stLbl $side")
                        put("ltp", round((md?.optDouble("ltp", 0.0) ?: 0.0) * 100.0) / 100.0)
                        put("oi", md?.optLong("oi", 0L) ?: 0L)
                        put("lot_size", lot)
                    }
                }

                rows.put(JSONObject().apply {
                    put("expiry", exp)
                    put("strike", strike)
                    put("is_atm", i == atmIdx)
                    put("lot_size", lot)
                    put("ce", buildOpt(ceRaw, ceIk, ceMeta, "CE") ?: JSONObject.NULL)
                    put("pe", buildOpt(peRaw, peIk, peMeta, "PE") ?: JSONObject.NULL)
                })
            }
        }

        return JSONObject().apply {
            put("symbol", symbol.uppercase())
            put("underlying_key", underlyingKey)
            put("spot", resolvedSpot?.let { round(it * 100.0) / 100.0 } ?: JSONObject.NULL)
            put("expiries", JSONArray(expiries))
            put("rows", rows)
            put("source", "upstox")
        }
    }

    fun placeSandboxOrder(
        sandboxToken: String,
        instrumentToken: String,
        side: String,
        quantity: Int,
        product: String,
        orderType: String,
        price: Double,
        tag: String = "cb-opt"
    ): JSONObject {
        val tok = sandboxToken.trim()
        if (tok.isEmpty()) throw RuntimeException("Save your Upstox Sandbox Token in Setup -> Sandbox Options API first.")
        val payload = JSONObject().apply {
            put("quantity", quantity)
            put("product", if (product == "D") "D" else "I")
            put("validity", "DAY")
            put("price", if (orderType == "LIMIT") price else 0.0)
            put("tag", tag.take(20))
            put("instrument_token", instrumentToken)
            put("order_type", if (orderType == "LIMIT") "LIMIT" else "MARKET")
            put("transaction_type", side.uppercase())
            put("disclosed_quantity", 0)
            put("trigger_price", 0)
            put("is_amo", false)
        }
        val mt = "application/json; charset=utf-8".toMediaType()
        for (path in listOf("/v3/order/place", "/v2/order/place")) {
            val req = Request.Builder()
                .url(UPSTOX_SANDBOX_BASE + path)
                .header("Authorization", "Bearer $tok")
                .header("Accept", "application/json")
                .post(payload.toString().toRequestBody(mt))
                .build()
            http.newCall(req).execute().use { r ->
                if (r.code == 401 || r.code == 403) throw TokenRejectedError("Sandbox token rejected (${r.code}).")
                val body = try { JSONObject(r.body?.string() ?: "{}") } catch (_: Exception) { JSONObject() }
                if (r.isSuccessful) {
                    val data = body.optJSONObject("data")
                    val ids = data?.optJSONArray("order_ids")
                    val oid = if (ids != null && ids.length() > 0) ids.getString(0) else data?.optString("order_id") ?: ""
                    return JSONObject().apply { put("order_id", oid); put("raw", body) }
                }
                if (r.code == 404 || r.code == 405) return@use
                throw RuntimeException("Sandbox HTTP ${r.code}: ${body.toString().take(180)}")
            }
        }
        throw RuntimeException("Sandbox order request failed")
    }

    fun cancelSandboxOrder(sandboxToken: String, orderId: String) {
        val tok = sandboxToken.trim()
        if (tok.isEmpty()) throw RuntimeException("Sandbox token required.")
        val req = Request.Builder()
            .url("$UPSTOX_SANDBOX_BASE/v2/order/cancel?order_id=${URLEncoder.encode(orderId, "UTF-8")}")
            .header("Authorization", "Bearer $tok")
            .header("Accept", "application/json")
            .delete()
            .build()
        http.newCall(req).execute().use { r ->
            if (!r.isSuccessful) throw RuntimeException("Sandbox cancel failed (${r.code})")
        }
    }

    fun sandboxOrderDetails(sandboxToken: String, orderId: String): JSONObject? {
        val tok = sandboxToken.trim()
        if (tok.isEmpty() || orderId.isEmpty()) return null
        return try {
            val req = Request.Builder()
                .url("$UPSTOX_SANDBOX_BASE/v2/order/details?order_id=${URLEncoder.encode(orderId, "UTF-8")}")
                .header("Authorization", "Bearer $tok")
                .header("Accept", "application/json")
                .get()
                .build()
            http.newCall(req).execute().use { r ->
                if (r.isSuccessful) JSONObject(r.body?.string() ?: "{}").optJSONObject("data") else null
            }
        } catch (_: Exception) { null }
    }
}

class MockDataProvider {
    private var cacheDay: LocalDate? = null
    private val candles = hashMapOf<String, List<Bar>>()
    private val dailyMap = hashMapOf<String, List<Bar>>()

    @Synchronized
    private fun buildSession(sym: String) {
        val day = LocalDate.now(MarketDb.IST)
        if (cacheDay != day) {
            candles.clear(); dailyMap.clear(); cacheDay = day
        }
        if (candles.containsKey(sym)) return
        val rng = Random((sym + ":" + day).hashCode())
        val base = 220.0 + rng.nextDouble() * 2600.0
        val arch = rng.nextDouble()
        val drift = when {
            arch < 0.16 -> 0.0005 + rng.nextDouble() * 0.0005
            arch < 0.32 -> -(0.0005 + rng.nextDouble() * 0.0005)
            else -> 0.0
        }
        val now = ZonedDateTime.now(MarketDb.IST)
        val start = day.atTime(9, 15).atZone(MarketDb.IST)
        val marketClosed = now.dayOfWeek.value >= 6 || now.hour < 9 || (now.hour == 9 && now.minute < 15) || now.hour >= 16
        val end = if (marketClosed) day.atTime(15, 25).atZone(MarketDb.IST) else minOf(now, day.atTime(15, 25).atZone(MarketDb.IST))

        val bars = mutableListOf<Bar>()
        var t = start
        var px = base
        while (!t.isAfter(end)) {
            val after10 = (t.hour * 60 + t.minute) > 10 * 60
            val step = (if (after10) drift else 0.0) + (rng.nextDouble() - 0.5) * 0.004
            val o = px
            val c = max(5.0, o * (1.0 + step))
            val h = max(o, c) * (1.0 + rng.nextDouble() * 0.0012)
            val l = min(o, c) * (1.0 - rng.nextDouble() * 0.0012)
            val vol = (10000 + rng.nextInt(90000)).toDouble()
            bars.add(Bar(t.toEpochSecond(), round(o * 100) / 100, round(h * 100) / 100, round(l * 100) / 100, round(c * 100) / 100, vol))
            px = c
            t = t.plusMinutes(5)
        }
        candles[sym] = bars
        var yd = day.minusDays(1)
        while (yd.dayOfWeek.value >= 6) yd = yd.minusDays(1)
        val pdTs = yd.atTime(9, 15).atZone(MarketDb.IST).toEpochSecond()
        val pdH = round(base * (1.003 + rng.nextDouble() * 0.006) * 100) / 100
        val pdL = round(base * (0.997 - rng.nextDouble() * 0.006) * 100) / 100
        dailyMap[sym] = listOf(Bar(pdTs, base, pdH, pdL, round(base * 100) / 100, 1200000.0))
    }

    @Synchronized
    fun intraday5m(sym: String): List<Bar> { buildSession(sym); return candles[sym] ?: emptyList() }
    @Synchronized
    fun daily(sym: String): List<Bar> { buildSession(sym); return dailyMap[sym] ?: emptyList() }

    @Synchronized
    fun ltp(syms: List<String>): Map<String, Double> {
        val out = hashMapOf<String, Double>()
        for (s in syms) {
            buildSession(s)
            val last = candles[s]?.lastOrNull()?.close ?: continue
            out[s] = round(last * (1.0 + (Random.nextDouble() - 0.5) * 0.0008) * 100) / 100
        }
        return out
    }

    private fun nextTwoExpiries(): List<String> {
        val today = LocalDate.now(MarketDb.IST)
        val out = mutableListOf<String>()
        var y = today.year; var m = today.monthValue
        repeat(4) {
            val nm = if (m < 12) m + 1 else 1
            val ny = if (m < 12) y else y + 1
            var d = LocalDate.of(ny, nm, 1).minusDays(1)
            while (d.dayOfWeek.value != 4) d = d.minusDays(1)
            if (!d.isBefore(today) && out.size < 2) out.add(d.toString())
            y = ny; m = nm
        }
        return out
    }

    private fun mockOptPx(sym: String, spot: Double, strike: Double, optType: String, expIdx: Int): Double {
        val intr = if (optType == "CE") max(0.0, spot - strike) else max(0.0, strike - spot)
        val dist = abs(spot - strike) / max(spot, 1.0)
        val tv = spot * (0.018 + 0.009 * expIdx) * max(0.08, 1.0 - dist * 10.0)
        val j = 0.985 + Random("$sym:$strike:$optType:${System.currentTimeMillis() / 15000}".hashCode()).nextDouble() * 0.03
        return round(max(0.5, (intr + tv) * j) * 100.0) / 100.0
    }

    fun optionChainTwoExpiries(symbol: String, spotPx: Double?, window: Int = 5): JSONObject {
        val sym = symbol.uppercase()
        buildSession(sym)
        val spot = spotPx ?: (candles[sym]?.lastOrNull()?.close ?: 1000.0)
        val step = when {
            spot < 100 -> 2.5; spot < 300 -> 5.0; spot < 800 -> 10.0; spot < 1600 -> 20.0; spot < 3500 -> 50.0; else -> 100.0
        }
        val atm = round(spot / step) * step
        val lot = max(100, (round(500000.0 / max(spot, 50.0) / 25.0) * 25).toInt())
        val expiries = nextTwoExpiries()
        val rows = JSONArray()
        expiries.forEachIndexed { ei, exp ->
            val tag = LocalDate.parse(exp).format(DateTimeFormatter.ofPattern("ddMMM")).uppercase()
            for (k in -window..window) {
                val st = round((atm + k * step) * 100) / 100
                val stLbl = if (st % 1.0 == 0.0) st.toInt().toString() else st.toString()
                rows.put(JSONObject().apply {
                    put("expiry", exp)
                    put("strike", st)
                    put("is_atm", k == 0)
                    put("lot_size", lot)
                    put("ce", JSONObject().apply {
                        put("instrument_key", "MOCK_FO|$sym|$exp|$stLbl|CE")
                        put("trading_symbol", "$sym $tag $stLbl CE")
                        put("ltp", mockOptPx(sym, spot, st, "CE", ei))
                        put("oi", 250000)
                        put("lot_size", lot)
                    })
                    put("pe", JSONObject().apply {
                        put("instrument_key", "MOCK_FO|$sym|$exp|$stLbl|PE")
                        put("trading_symbol", "$sym $tag $stLbl PE")
                        put("ltp", mockOptPx(sym, spot, st, "PE", ei))
                        put("oi", 250000)
                        put("lot_size", lot)
                    })
                })
            }
        }
        return JSONObject().apply {
            put("symbol", sym)
            put("underlying_key", sym)
            put("spot", round(spot * 100) / 100)
            put("expiries", JSONArray(expiries))
            put("rows", rows)
            put("source", "mock")
        }
    }

    fun quotesLtp(instKeys: List<String>): Map<String, Double> {
        val out = hashMapOf<String, Double>()
        val firstExp = nextTwoExpiries().firstOrNull() ?: ""
        for (ik in instKeys) {
            val parts = ik.split("|")
            if (parts.size == 5 && parts[0] == "MOCK_FO") {
                val sym = parts[1]; val exp = parts[2]; val st = parts[3].toDoubleOrNull() ?: continue; val ot = parts[4]
                buildSession(sym)
                val spot = candles[sym]?.lastOrNull()?.close ?: 1000.0
                out[ik] = mockOptPx(sym, spot, st, ot, if (exp == firstExp) 0 else 1)
            }
        }
        return out
    }
}
