package com.livedashboard.app

import org.json.JSONArray
import org.json.JSONObject
import java.time.Instant
import java.time.LocalDate
import java.time.format.DateTimeFormatter
import java.util.TreeMap
import kotlin.math.abs
import kotlin.math.max
import kotlin.math.min
import kotlin.math.round

object AnalysisEngine {
    const val CALC_VER = 5
    private const val CANDLE_SECS = 300L
    private val FIRST_START = 9 * 60 + 15
    private val FIRST_END = 9 * 60 + 30
    private val HM_FMT: DateTimeFormatter = DateTimeFormatter.ofPattern("HH:mm")

    private fun r2(v: Double): Double = round(v * 100.0) / 100.0

    fun parseHhmm(value: String?, defMin: Int): Int {
        if (!value.isNullOrBlank() && ":" in value) {
            val parts = value.trim().split(":", limit = 2)
            val h = parts[0].toIntOrNull()
            val m = parts[1].toIntOrNull()
            if (h != null && m != null) {
                val mins = h * 60 + m
                if (mins in (9 * 60 + 15)..(15 * 60 + 25)) return mins
            }
        }
        return defMin
    }

    fun fmtHhmm(mins: Int): String = "%02d:%02d".format(mins / 60, mins % 60)

    private fun hmMins(ts: Long): Int {
        val z = Instant.ofEpochSecond(ts).atZone(MarketDb.IST)
        return z.hour * 60 + z.minute
    }

    private fun hmStr(ts: Long): String = Instant.ofEpochSecond(ts).atZone(MarketDb.IST).format(HM_FMT)

    private fun minuteOfSession(ts: Long): Int {
        val z = Instant.ofEpochSecond(ts).atZone(MarketDb.IST)
        return (z.hour - 9) * 60 + z.minute - 15
    }

    private fun sideOf(px: Double?, hi: Double?, lo: Double?): String? {
        if (px == null || hi == null || lo == null) return null
        return when {
            px > hi -> "up"
            px < lo -> "down"
            else -> null
        }
    }

    fun analyzeBars(
        sym: String,
        rawBars: List<Bar>,
        prevHl: PrevHl?,
        cutoffMin: Int? = null,
        livePx: Double? = null,
        requireClosedCb: Boolean = false,
        cbStartMins: Int = 9 * 60 + 15,
        cbEndMins: Int = 10 * 60,
        livePrevClose: Double? = null
    ): JSONObject? {
        val bars = if (cutoffMin != null) {
            val cap = max(cutoffMin, 5)
            rawBars.filter { minuteOfSession(it.ts) + 5 <= cap }
        } else rawBars
        if (bars.isEmpty()) return null

        val cs = if (cbStartMins > cbEndMins) 9 * 60 + 15 else cbStartMins
        val ce = cbEndMins
        val dayOpen = bars.first().open
        val lastC = if (livePx != null && livePx > 0) livePx else bars.last().close
        val ph = prevHl?.high
        val pl = prevHl?.low
        val pc = prevHl?.close

        val w15 = bars.filter { hmMins(it.ts) in FIRST_START until FIRST_END }
        val hasAfter15 = bars.any { hmMins(it.ts) >= FIRST_END }
        val fh = if (w15.isNotEmpty() && hasAfter15) w15.maxOf { it.high } else null
        val fl = if (w15.isNotEmpty() && hasAfter15) w15.minOf { it.low } else null

        val wcb = bars.filter { hmMins(it.ts) in cs..ce }
        val hasAfterCb = bars.any { hmMins(it.ts) > ce }
        val cbHi = if (wcb.isNotEmpty() && hasAfterCb) wcb.maxOf { it.high } else null
        val cbLo = if (wcb.isNotEmpty() && hasAfterCb) wcb.minOf { it.low } else null
        val cbStartTs = if (wcb.isNotEmpty()) wcb.first().ts else null
        val cbEndTs = if (wcb.isNotEmpty()) wcb.last().ts else null

        val nowTs = System.currentTimeMillis() / 1000L

        var firstSide: String? = null
        var brokeUp = false
        var brokeDn = false
        if (fh != null && fl != null) {
            for (b in bars) {
                if (hmMins(b.ts) >= FIRST_END && (!requireClosedCb || nowTs >= b.ts + CANDLE_SECS)) {
                    if (b.close > fh) {
                        brokeUp = true
                        if (firstSide == null) firstSide = "up"
                    } else if (b.close < fl) {
                        brokeDn = true
                        if (firstSide == null) firstSide = "down"
                    }
                }
            }
        }
        val discarded = brokeUp && brokeDn

        var cbSide: String? = null
        var cbTs: Long? = null
        var cbLevel: Double? = null
        var cbClose: Double? = null
        if (!discarded && cbHi != null && cbLo != null) {
            for (b in bars) {
                if (hmMins(b.ts) > ce && (!requireClosedCb || nowTs >= b.ts + CANDLE_SECS)) {
                    if (b.close > cbHi) {
                        cbSide = "up"; cbTs = b.ts; cbLevel = cbHi; cbClose = b.close; break
                    }
                    if (b.close < cbLo) {
                        cbSide = "down"; cbTs = b.ts; cbLevel = cbLo; cbClose = b.close; break
                    }
                }
            }
        }

        var pdFirstTime: String? = null
        var first15FirstTime: String? = null
        for (b in bars) {
            if (pdFirstTime == null && ph != null && pl != null && (b.close > ph || b.close < pl)) {
                pdFirstTime = hmStr(b.ts)
            }
            if (first15FirstTime == null && fh != null && fl != null && hmMins(b.ts) >= FIRST_END && (b.close > fh || b.close < fl)) {
                first15FirstTime = hmStr(b.ts)
            }
        }

        val pdBreak = sideOf(lastC, ph, pl)
        val firstBreak = sideOf(lastC, fh, fl)
        val pdAtCb = if (cbClose != null) sideOf(cbClose, ph, pl) else null
        val firstAtCb = if (cbClose != null) sideOf(cbClose, fh, fl) else null
        val cbTimeStr = cbTs?.let { hmStr(it) }
        val cbM = cbTs?.let { hmMins(it) } ?: -1
        val cbIn1015 = cbTs != null && cbM > ce && cbM <= ce + 15
        val cbIn1011 = cbTs != null && cbM > ce && cbM <= ce + 60
        val alignedAtCb = cbSide != null && pdAtCb == cbSide && firstAtCb == cbSide

        val dirExpected = if (lastC - (pc ?: dayOpen) >= 0) "up" else "down"
        val logicStatus = when {
            discarded -> "missed"
            alignedAtCb && cbSide == dirExpected -> "worked"
            cbSide == dirExpected || (pdBreak == dirExpected && firstBreak == dirExpected) -> "partial"
            else -> "missed"
        }

        val baseRef = pc ?: livePrevClose ?: dayOpen
        val eodPct = if (baseRef != 0.0) r2((lastC - baseRef) / baseRef * 100.0) else null
        val openPct = if (dayOpen != 0.0) r2((lastC - dayOpen) / dayOpen * 100.0) else null

        val pre10 = bars.filter { hmMins(it.ts) < ce }
        val post10 = bars.filter { hmMins(it.ts) >= ce }
        val post10Pct = if (pre10.isNotEmpty() && post10.isNotEmpty() && pre10.last().close != 0.0) {
            r2((lastC - pre10.last().close) / pre10.last().close * 100.0)
        } else null

        val bars15 = bars.filter { hmMins(it.ts) < FIRST_END }
        val c15Ready = bars15.isNotEmpty() && (
            hasAfter15 || (livePx != null && livePx > 0 && hmMins(bars15.last().ts) == 9 * 60 + 25 && nowTs >= bars15.last().ts + CANDLE_SECS)
        )
        val c15 = if (c15Ready) bars15.last().close else null
        val post15Pct = if (c15 != null && c15 != 0.0) r2((lastC - c15) / c15 * 100.0) else null
        val dirHint = firstSide ?: cbSide
        val gradualScore = if (c15 != null && c15 != 0.0) {
            val after15 = bars.filter { hmMins(it.ts) >= FIRST_END }
            var best = 0.0
            when (dirHint) {
                "up" -> {
                    for (b in after15) best = max(best, (b.high - c15) / c15 * 100.0)
                    if (after15.isNotEmpty() || (livePx != null && livePx > 0.0)) {
                        best = max(best, (lastC - c15) / c15 * 100.0)
                    }
                }
                "down" -> {
                    for (b in after15) best = max(best, (c15 - b.low) / c15 * 100.0)
                    if (after15.isNotEmpty() || (livePx != null && livePx > 0.0)) {
                        best = max(best, (c15 - lastC) / c15 * 100.0)
                    }
                }
                else -> {
                    for (b in after15) {
                        best = max(best, (b.high - c15) / c15 * 100.0)
                        best = max(best, (c15 - b.low) / c15 * 100.0)
                    }
                    if (post15Pct != null) best = max(best, abs(post15Pct))
                }
            }
            r2(best)
        } else 0.0

        return JSONObject().apply {
            put("symbol", sym)
            put("open", r2(dayOpen))
            put("close", r2(lastC))
            put("high", r2(bars.maxOf { it.high }))
            put("low", r2(bars.minOf { it.low }))
            put("prev_high", ph?.let { r2(it) } ?: JSONObject.NULL)
            put("prev_low", pl?.let { r2(it) } ?: JSONObject.NULL)
            put("prev_close", (pc ?: livePrevClose)?.let { r2(it) } ?: JSONObject.NULL)
            put("first_high", fh?.let { r2(it) } ?: JSONObject.NULL)
            put("first_low", fl?.let { r2(it) } ?: JSONObject.NULL)
            put("first_side", firstSide ?: JSONObject.NULL)
            put("discarded", discarded)
            put("cb_high", cbHi?.let { r2(it) } ?: JSONObject.NULL)
            put("cb_low", cbLo?.let { r2(it) } ?: JSONObject.NULL)
            put("cb_start_ts", cbStartTs ?: JSONObject.NULL)
            put("cb_end_ts", cbEndTs ?: JSONObject.NULL)
            put("cb", cbSide ?: JSONObject.NULL)
            put("cb_time", cbTimeStr ?: JSONObject.NULL)
            put("cb_ts", cbTs ?: JSONObject.NULL)
            put("cb_level", cbLevel?.let { r2(it) } ?: JSONObject.NULL)
            put("cb_in_10_15", cbIn1015)
            put("cb_in_10_11", cbIn1011)
            put("pd_time", pdFirstTime ?: JSONObject.NULL)
            put("first_time", first15FirstTime ?: JSONObject.NULL)
            put("pd_break", pdBreak ?: JSONObject.NULL)
            put("first_break", firstBreak ?: JSONObject.NULL)
            put("pd_at_cb", pdAtCb ?: JSONObject.NULL)
            put("first_at_cb", firstAtCb ?: JSONObject.NULL)
            put("aligned_at_cb", alignedAtCb)
            put("logic_status", logicStatus)
            put("chg_pct", eodPct ?: JSONObject.NULL)
            put("open_pct", openPct ?: JSONObject.NULL)
            put("post10_pct", post10Pct ?: JSONObject.NULL)
            put("post15_pct", post15Pct ?: JSONObject.NULL)
            put("c15", c15?.let { r2(it) } ?: JSONObject.NULL)
            put("gradual_score", gradualScore)
            put("bars", bars.size)
        }
    }

    fun rankGradualLeaders(items: List<JSONObject>, limit: Int = 5): Pair<List<JSONObject>, List<JSONObject>> {
        val bulls = items.filter {
            !it.optBoolean("discarded", false) &&
                it.optString("first_side") == "up" &&
                !it.isNull("post15_pct") && it.optDouble("post15_pct", 0.0) > 0.0
        }.sortedWith(
            compareByDescending<JSONObject> { it.optDouble("gradual_score", 0.0) }
                .thenByDescending { it.optDouble("chg_pct", 0.0) }
        )

        val bears = items.filter {
            !it.optBoolean("discarded", false) &&
                it.optString("first_side") == "down" &&
                !it.isNull("post15_pct") && it.optDouble("post15_pct", 0.0) < 0.0
        }.sortedWith(
            compareByDescending<JSONObject> { it.optDouble("gradual_score", 0.0) }
                .thenBy { it.optDouble("chg_pct", 0.0) }
        )

        return bulls.take(limit) to bears.take(limit)
    }

    fun computeDayOnce(db: MarketDb, day: String, force: Boolean = false, cbStart: Int = 9 * 60 + 15, cbEnd: Int = 10 * 60): JSONObject? {
        val todayStr = LocalDate.now(MarketDb.IST).toString()
        val winStr = "${fmtHhmm(cbStart)}-${fmtHhmm(cbEnd)}"
        if (!force) {
            val existing = db.getEodMeta(day)
            if (existing != null) {
                val sameWin = existing.optString("cb_window") == winStr
                val sameVer = existing.optInt("calc_ver") == CALC_VER
                val bulls = existing.optJSONArray("top5_bull")
                val bears = existing.optJSONArray("top5_bear")
                val sample = bulls?.optJSONObject(0) ?: bears?.optJSONObject(0)
                val hasSchema = sample == null || (sample.has("logic_status") && sample.has("post15_pct"))
                if (hasSchema && sameWin && sameVer) {
                    if (day != todayStr) return existing
                    val mxTs = db.latestBarTsForDay(day)
                    if (mxTs != null) {
                        val mxIso = Instant.ofEpochSecond(mxTs).atZone(MarketDb.IST).withNano(0).format(DateTimeFormatter.ISO_OFFSET_DATE_TIME)
                        if (mxIso <= existing.optString("computed_at")) return existing
                    }
                }
            }
        }

        val (bySym, prevMap) = db.loadDayBars(day)
        if (bySym.isEmpty()) return null

        val summaries = mutableListOf<JSONObject>()
        val timeline = TreeMap<String, IntArray>() // [0]=up, [1]=down
        var bull1011 = 0
        var bear1011 = 0
        val minBars = if (day == todayStr) 1 else 12

        for ((sym, bars) in bySym) {
            if (bars.size < minBars) continue
            val item = analyzeBars(sym, bars, prevMap[sym], null, null, false, cbStart, cbEnd) ?: continue
            summaries.add(item)
            val cbSide = if (item.isNull("cb")) null else item.optString("cb")
            val cbTime = if (item.isNull("cb_time")) null else item.optString("cb_time")
            if (cbSide != null && cbTime != null) {
                val bkt = timeline.getOrPut(cbTime) { intArrayOf(0, 0) }
                if (cbSide == "up") bkt[0]++ else bkt[1]++
                if (item.optBoolean("cb_in_10_11")) {
                    if (cbSide == "up") bull1011++ else bear1011++
                }
            }
        }

        val (top5Bull, top5Bear) = rankGradualLeaders(summaries, 5)
        val tlArr = JSONArray()
        for ((tm, counts) in timeline) {
            tlArr.put(JSONObject().apply { put("time", tm); put("up", counts[0]); put("down", counts[1]) })
        }

        val meta = JSONObject().apply {
            put("day", day)
            put("computed_at", MarketDb.nowIsoIst())
            put("cb_window", winStr)
            put("calc_ver", CALC_VER)
            put("total_stocks", summaries.size)
            put("bull_cb_10_11", bull1011)
            put("bear_cb_10_11", bear1011)
            put("top5_bull", JSONArray(top5Bull))
            put("top5_bear", JSONArray(top5Bear))
            put("timeline", tlArr)
        }
        db.saveEodDay(day, meta, summaries)
        return meta
    }

    fun getEodDay(db: MarketDb, day: String, cbStart: Int, cbEnd: Int): JSONObject? {
        val meta = computeDayOnce(db, day, false, cbStart, cbEnd) ?: return null
        val stocks = db.getEodSummaryList(day).sortedByDescending { abs(it.optDouble("gradual_score", 0.0)) }
        meta.put("stocks", JSONArray(stocks))
        return meta
    }

    fun replayFrame(db: MarketDb, day: String, minuteRaw: Int, cbStart: Int, cbEnd: Int): JSONObject? {
        val (bySym, prevMap) = db.loadDayBars(day)
        if (bySym.isEmpty()) return null
        val minute = min(375, max(5, minuteRaw))
        val stocks = mutableListOf<JSONObject>()
        val timeline = TreeMap<String, IntArray>()
        var bull1011 = 0
        var bear1011 = 0

        for ((sym, bars) in bySym) {
            val item = analyzeBars(sym, bars, prevMap[sym], minute, null, false, cbStart, cbEnd) ?: continue
            stocks.add(item)
            val cbSide = if (item.isNull("cb")) null else item.optString("cb")
            val cbTime = if (item.isNull("cb_time")) null else item.optString("cb_time")
            if (cbSide != null && cbTime != null) {
                val bkt = timeline.getOrPut(cbTime) { intArrayOf(0, 0) }
                if (cbSide == "up") bkt[0]++ else bkt[1]++
                if (item.optBoolean("cb_in_10_11")) {
                    if (cbSide == "up") bull1011++ else bear1011++
                }
            }
        }

        val (bullSorted, bearSorted) = rankGradualLeaders(stocks, 10)
        val tlArr = JSONArray()
        for ((tm, counts) in timeline) {
            tlArr.put(JSONObject().apply { put("time", tm); put("up", counts[0]); put("down", counts[1]) })
        }
        val tot = 555 + minute
        val sortedStocks = stocks.sortedByDescending { abs(it.optDouble("gradual_score", it.optDouble("chg_pct", 0.0))) }
        return JSONObject().apply {
            put("day", day)
            put("minute", minute)
            put("time_str", "%02d:%02d".format(tot / 60, tot % 60))
            put("cb_window", "${fmtHhmm(cbStart)}-${fmtHhmm(cbEnd)}")
            put("total_stocks", stocks.size)
            put("bull_cb_10_11", bull1011)
            put("bear_cb_10_11", bear1011)
            put("top5_bull", JSONArray(bullSorted.take(5)))
            put("top5_bear", JSONArray(bearSorted.take(5)))
            put("top10_bull", JSONArray(bullSorted))
            put("top10_bear", JSONArray(bearSorted))
            put("top_bull", JSONArray(bullSorted))
            put("top_bear", JSONArray(bearSorted))
            put("timeline", tlArr)
            put("stocks", JSONArray(sortedStocks))
        }
    }

    fun getStockHistoryCandles(
        db: MarketDb,
        day: String,
        symbol: String,
        cutoffMin: Int?,
        cbStart: Int,
        cbEnd: Int,
        includePrev: Boolean
    ): JSONObject {
        val sym = symbol.uppercase()
        val (allBars, ph) = db.loadSymbolDayBars(day, sym)
        val meta = analyzeBars(sym, allBars, ph, cutoffMin, null, false, cbStart, cbEnd)
        var bars = if (cutoffMin != null) {
            val cap = max(cutoffMin, 5)
            allBars.filter { minuteOfSession(it.ts) + 5 <= cap }
        } else allBars
        val sessionStartTs = bars.firstOrNull()?.ts
        if (includePrev && bars.isNotEmpty()) {
            val prevBars = db.loadPrevSessionBars(sym, day)
            if (prevBars.isNotEmpty()) {
                val seen = bars.map { it.ts }.toHashSet()
                bars = prevBars.filter { it.ts !in seen } + bars
            }
        }
        return JSONObject().apply {
            put("day", day)
            put("symbol", sym)
            put("candles", JSONArray(bars.map { it.toJsonArray() }))
            put("meta", meta ?: JSONObject.NULL)
            put("session_start_ts", sessionStartTs ?: JSONObject.NULL)
        }
    }
}
