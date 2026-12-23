package com.livedashboard.app

import android.content.ContentValues
import android.content.Context
import android.database.sqlite.SQLiteDatabase
import android.database.sqlite.SQLiteOpenHelper
import org.json.JSONArray
import org.json.JSONObject
import java.time.Instant
import java.time.ZoneId
import java.time.format.DateTimeFormatter

data class Bar(
    val ts: Long,
    val open: Double,
    val high: Double,
    val low: Double,
    val close: Double,
    val volume: Double
) {
    fun toJsonArray(): JSONArray = JSONArray().apply {
        put(ts); put(open); put(high); put(low); put(close); put(volume)
    }
}

data class PrevHl(
    val forDate: String = "",
    val date: String = "",
    val high: Double,
    val low: Double,
    val close: Double
)

class MarketDb(context: Context) : SQLiteOpenHelper(context, "live_dashboard.db", null, 1) {

    companion object {
        val IST: ZoneId = ZoneId.of("Asia/Kolkata")
        private val ISO_SEC: DateTimeFormatter = DateTimeFormatter.ISO_OFFSET_DATE_TIME
        fun nowIsoIst(): String = Instant.now().atZone(IST).withNano(0).format(ISO_SEC)
    }

    override fun onCreate(db: SQLiteDatabase) {
        db.execSQL(
            """
            CREATE TABLE IF NOT EXISTS bars_5m (
                symbol TEXT NOT NULL,
                day TEXT NOT NULL,
                ts INTEGER NOT NULL,
                open REAL NOT NULL,
                high REAL NOT NULL,
                low REAL NOT NULL,
                close REAL NOT NULL,
                volume REAL NOT NULL DEFAULT 0,
                PRIMARY KEY (symbol, ts)
            )
            """.trimIndent()
        )
        db.execSQL("CREATE INDEX IF NOT EXISTS idx_bars5_day ON bars_5m (day, symbol, ts)")

        db.execSQL(
            """
            CREATE TABLE IF NOT EXISTS bars_1d (
                symbol TEXT NOT NULL,
                day TEXT NOT NULL,
                open REAL NOT NULL,
                high REAL NOT NULL,
                low REAL NOT NULL,
                close REAL NOT NULL,
                volume REAL NOT NULL DEFAULT 0,
                PRIMARY KEY (symbol, day)
            )
            """.trimIndent()
        )
        db.execSQL("CREATE INDEX IF NOT EXISTS idx_bars1d_sym ON bars_1d (symbol, day)")

        db.execSQL(
            """
            CREATE TABLE IF NOT EXISTS eod_summary (
                day TEXT NOT NULL,
                symbol TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                PRIMARY KEY (day, symbol)
            )
            """.trimIndent()
        )

        db.execSQL(
            """
            CREATE TABLE IF NOT EXISTS eod_day_meta (
                day TEXT PRIMARY KEY,
                computed_at TEXT NOT NULL,
                total_stocks INTEGER NOT NULL,
                bull_cb_10_11 INTEGER NOT NULL,
                bear_cb_10_11 INTEGER NOT NULL,
                top3_bull_json TEXT NOT NULL,
                top3_bear_json TEXT NOT NULL,
                timeline_counts_json TEXT NOT NULL,
                cb_window TEXT NOT NULL DEFAULT '09:15-10:00',
                calc_ver INTEGER NOT NULL DEFAULT 4
            )
            """.trimIndent()
        )

        db.execSQL(
            """
            CREATE TABLE IF NOT EXISTS sandbox_orders (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                order_id TEXT NOT NULL,
                mode TEXT NOT NULL,
                created_at TEXT NOT NULL,
                underlying TEXT NOT NULL,
                trading_symbol TEXT NOT NULL,
                instrument_token TEXT NOT NULL,
                expiry TEXT NOT NULL,
                strike REAL NOT NULL,
                option_type TEXT NOT NULL,
                side TEXT NOT NULL,
                lots INTEGER NOT NULL,
                lot_size INTEGER NOT NULL,
                quantity INTEGER NOT NULL,
                product TEXT NOT NULL,
                order_type TEXT NOT NULL,
                order_price REAL NOT NULL,
                exit_price REAL,
                realized_pnl REAL,
                status TEXT NOT NULL,
                tag TEXT NOT NULL DEFAULT '',
                raw_json TEXT NOT NULL DEFAULT '{}'
            )
            """.trimIndent()
        )
        db.execSQL("CREATE INDEX IF NOT EXISTS idx_sb_created ON sandbox_orders (created_at DESC)")

        db.execSQL(
            """
            CREATE TABLE IF NOT EXISTS app_kv (
                k TEXT PRIMARY KEY,
                v TEXT NOT NULL
            )
            """.trimIndent()
        )
    }

    override fun onUpgrade(db: SQLiteDatabase, oldVersion: Int, newVersion: Int) = onCreate(db)

    // ---------- KV Settings / Cache ----------
    @Synchronized
    fun getKv(key: String): String? {
        readableDatabase.rawQuery("SELECT v FROM app_kv WHERE k = ?", arrayOf(key)).use { c ->
            return if (c.moveToFirst()) c.getString(0) else null
        }
    }

    @Synchronized
    fun setKv(key: String, value: String) {
        val cv = ContentValues().apply {
            put("k", key)
            put("v", value)
        }
        writableDatabase.insertWithOnConflict("app_kv", null, cv, SQLiteDatabase.CONFLICT_REPLACE)
    }

    // ---------- Bars Storage ----------
    @Synchronized
    fun storeBars(sym: String, bars5m: List<Bar>, bars1d: List<Bar>): Set<String> {
        val touched = linkedSetOf<String>()
        val db = writableDatabase
        db.beginTransaction()
        try {
            for (b in bars5m) {
                val day = Instant.ofEpochSecond(b.ts).atZone(IST).toLocalDate().toString()
                touched.add(day)
                val cv = ContentValues().apply {
                    put("symbol", sym)
                    put("day", day)
                    put("ts", b.ts)
                    put("open", b.open)
                    put("high", b.high)
                    put("low", b.low)
                    put("close", b.close)
                    put("volume", b.volume)
                }
                db.insertWithOnConflict("bars_5m", null, cv, SQLiteDatabase.CONFLICT_REPLACE)
            }
            for (b in bars1d) {
                val day = Instant.ofEpochSecond(b.ts).atZone(IST).toLocalDate().toString()
                val cv = ContentValues().apply {
                    put("symbol", sym)
                    put("day", day)
                    put("open", b.open)
                    put("high", b.high)
                    put("low", b.low)
                    put("close", b.close)
                    put("volume", b.volume)
                }
                db.insertWithOnConflict("bars_1d", null, cv, SQLiteDatabase.CONFLICT_REPLACE)
            }
            db.setTransactionSuccessful()
        } finally {
            db.endTransaction()
        }
        return touched
    }

    @Synchronized
    fun persistSessionSnapshot(candlesBySym: Map<String, List<Bar>>, prevHlBySym: Map<String, PrevHl>): String? {
        var latestDay: String? = null
        val db = writableDatabase
        db.beginTransaction()
        try {
            for ((sym, bars) in candlesBySym) {
                if (bars.isEmpty()) continue
                for (b in bars) {
                    val d = Instant.ofEpochSecond(b.ts).atZone(IST).toLocalDate().toString()
                    if (latestDay == null || d > latestDay!!) latestDay = d
                    val cv = ContentValues().apply {
                        put("symbol", sym)
                        put("day", d)
                        put("ts", b.ts)
                        put("open", b.open)
                        put("high", b.high)
                        put("low", b.low)
                        put("close", b.close)
                        put("volume", b.volume)
                    }
                    db.insertWithOnConflict("bars_5m", null, cv, SQLiteDatabase.CONFLICT_REPLACE)
                }
                val ph = prevHlBySym[sym]
                if (ph != null && ph.date.isNotEmpty()) {
                    val cv = ContentValues().apply {
                        put("symbol", sym)
                        put("day", ph.date)
                        put("open", ph.close)
                        put("high", ph.high)
                        put("low", ph.low)
                        put("close", ph.close)
                        put("volume", 0.0)
                    }
                    db.insertWithOnConflict("bars_1d", null, cv, SQLiteDatabase.CONFLICT_IGNORE)
                }
            }
            db.setTransactionSuccessful()
        } finally {
            db.endTransaction()
        }
        return latestDay
    }

    @Synchronized
    fun listDates(): List<String> {
        val out = mutableListOf<String>()
        readableDatabase.rawQuery(
            "SELECT day FROM bars_5m GROUP BY day HAVING COUNT(DISTINCT symbol) >= 20 ORDER BY day DESC",
            null
        ).use { c ->
            while (c.moveToNext()) out.add(c.getString(0))
        }
        if (out.isEmpty()) {
            readableDatabase.rawQuery(
                "SELECT day FROM bars_5m GROUP BY day HAVING COUNT(DISTINCT symbol) >= 1 ORDER BY day DESC",
                null
            ).use { c ->
                while (c.moveToNext()) out.add(c.getString(0))
            }
        }
        return out
    }

    @Synchronized
    fun loadDayBars(day: String): Pair<Map<String, List<Bar>>, Map<String, PrevHl>> {
        val bySym = linkedMapOf<String, MutableList<Bar>>()
        readableDatabase.rawQuery(
            "SELECT symbol, ts, open, high, low, close, volume FROM bars_5m WHERE day = ? ORDER BY symbol, ts",
            arrayOf(day)
        ).use { c ->
            while (c.moveToNext()) {
                val sym = c.getString(0)
                val bar = Bar(c.getLong(1), c.getDouble(2), c.getDouble(3), c.getDouble(4), c.getDouble(5), c.getDouble(6))
                bySym.getOrPut(sym) { mutableListOf() }.add(bar)
            }
        }
        val prevMap = hashMapOf<String, PrevHl>()
        readableDatabase.rawQuery(
            """
            SELECT b1.symbol, b1.day, b1.high, b1.low, b1.close
            FROM bars_1d b1
            INNER JOIN (SELECT symbol, MAX(day) AS prev_day FROM bars_1d WHERE day < ? GROUP BY symbol) p
            ON b1.symbol = p.symbol AND b1.day = p.prev_day
            """.trimIndent(),
            arrayOf(day)
        ).use { c ->
            while (c.moveToNext()) {
                prevMap[c.getString(0)] = PrevHl(forDate = day, date = c.getString(1), high = c.getDouble(2), low = c.getDouble(3), close = c.getDouble(4))
            }
        }
        return bySym to prevMap
    }

    @Synchronized
    fun loadSymbolDayBars(day: String, symbol: String): Pair<List<Bar>, PrevHl?> {
        val bars = mutableListOf<Bar>()
        readableDatabase.rawQuery(
            "SELECT ts, open, high, low, close, volume FROM bars_5m WHERE day = ? AND symbol = ? ORDER BY ts",
            arrayOf(day, symbol)
        ).use { c ->
            while (c.moveToNext()) {
                bars.add(Bar(c.getLong(0), c.getDouble(1), c.getDouble(2), c.getDouble(3), c.getDouble(4), c.getDouble(5)))
            }
        }
        var ph: PrevHl? = null
        readableDatabase.rawQuery(
            "SELECT day, high, low, close FROM bars_1d WHERE symbol = ? AND day < ? ORDER BY day DESC LIMIT 1",
            arrayOf(symbol, day)
        ).use { c ->
            if (c.moveToFirst()) {
                ph = PrevHl(forDate = day, date = c.getString(0), high = c.getDouble(1), low = c.getDouble(2), close = c.getDouble(3))
            }
        }
        return bars to ph
    }

    @Synchronized
    fun loadPrevSessionBars(symbol: String, beforeDay: String): List<Bar> {
        var prevDay: String? = null
        readableDatabase.rawQuery(
            "SELECT MAX(day) FROM bars_5m WHERE symbol = ? AND day < ?",
            arrayOf(symbol, beforeDay)
        ).use { c ->
            if (c.moveToFirst() && !c.isNull(0)) prevDay = c.getString(0)
        }
        val pd = prevDay ?: return emptyList()
        val out = mutableListOf<Bar>()
        readableDatabase.rawQuery(
            "SELECT ts, open, high, low, close, volume FROM bars_5m WHERE symbol = ? AND day = ? ORDER BY ts",
            arrayOf(symbol, pd)
        ).use { c ->
            while (c.moveToNext()) {
                out.add(Bar(c.getLong(0), c.getDouble(1), c.getDouble(2), c.getDouble(3), c.getDouble(4), c.getDouble(5)))
            }
        }
        return out
    }

    @Synchronized
    fun getEodMeta(day: String): JSONObject? {
        readableDatabase.rawQuery("SELECT * FROM eod_day_meta WHERE day = ?", arrayOf(day)).use { c ->
            if (!c.moveToFirst()) return null
            return JSONObject().apply {
                put("day", c.getString(c.getColumnIndexOrThrow("day")))
                put("computed_at", c.getString(c.getColumnIndexOrThrow("computed_at")))
                put("total_stocks", c.getInt(c.getColumnIndexOrThrow("total_stocks")))
                put("bull_cb_10_11", c.getInt(c.getColumnIndexOrThrow("bull_cb_10_11")))
                put("bear_cb_10_11", c.getInt(c.getColumnIndexOrThrow("bear_cb_10_11")))
                put("top5_bull", JSONArray(c.getString(c.getColumnIndexOrThrow("top3_bull_json"))))
                put("top5_bear", JSONArray(c.getString(c.getColumnIndexOrThrow("top3_bear_json"))))
                put("timeline", JSONArray(c.getString(c.getColumnIndexOrThrow("timeline_counts_json"))))
                put("cb_window", c.getString(c.getColumnIndexOrThrow("cb_window")))
                put("calc_ver", c.getInt(c.getColumnIndexOrThrow("calc_ver")))
            }
        }
    }

    @Synchronized
    fun latestBarTsForDay(day: String): Long? {
        readableDatabase.rawQuery("SELECT MAX(ts) FROM bars_5m WHERE day = ?", arrayOf(day)).use { c ->
            return if (c.moveToFirst() && !c.isNull(0)) c.getLong(0) else null
        }
    }

    @Synchronized
    fun saveEodDay(day: String, meta: JSONObject, summaries: List<JSONObject>) {
        val db = writableDatabase
        db.beginTransaction()
        try {
            db.delete("eod_summary", "day = ?", arrayOf(day))
            for (s in summaries) {
                val cv = ContentValues().apply {
                    put("day", day)
                    put("symbol", s.getString("symbol"))
                    put("payload_json", s.toString())
                }
                db.insert("eod_summary", null, cv)
            }
            val cvMeta = ContentValues().apply {
                put("day", day)
                put("computed_at", meta.getString("computed_at"))
                put("total_stocks", meta.getInt("total_stocks"))
                put("bull_cb_10_11", meta.getInt("bull_cb_10_11"))
                put("bear_cb_10_11", meta.getInt("bear_cb_10_11"))
                put("top3_bull_json", meta.getJSONArray("top5_bull").toString())
                put("top3_bear_json", meta.getJSONArray("top5_bear").toString())
                put("timeline_counts_json", meta.getJSONArray("timeline").toString())
                put("cb_window", meta.getString("cb_window"))
                put("calc_ver", meta.getInt("calc_ver"))
            }
            db.insertWithOnConflict("eod_day_meta", null, cvMeta, SQLiteDatabase.CONFLICT_REPLACE)
            db.setTransactionSuccessful()
        } finally {
            db.endTransaction()
        }
    }

    @Synchronized
    fun getEodSummaryList(day: String): List<JSONObject> {
        val out = mutableListOf<JSONObject>()
        readableDatabase.rawQuery("SELECT payload_json FROM eod_summary WHERE day = ?", arrayOf(day)).use { c ->
            while (c.moveToNext()) out.add(JSONObject(c.getString(0)))
        }
        return out
    }

    // ---------- Sandbox Orders ----------
    @Synchronized
    fun recordSandboxOrder(order: JSONObject): JSONObject {
        val cv = ContentValues().apply {
            put("order_id", order.optString("order_id"))
            put("mode", order.optString("mode", "mock"))
            put("created_at", order.optString("created_at").ifEmpty { nowIsoIst() })
            put("underlying", order.optString("underlying").uppercase())
            put("trading_symbol", order.optString("trading_symbol"))
            put("instrument_token", order.optString("instrument_token"))
            put("expiry", order.optString("expiry"))
            put("strike", order.optDouble("strike", 0.0))
            put("option_type", order.optString("option_type", "CE").uppercase())
            put("side", order.optString("side", "BUY").uppercase())
            put("lots", order.optInt("lots", 1))
            put("lot_size", order.optInt("lot_size", 1))
            put("quantity", order.optInt("quantity", 1))
            put("product", order.optString("product", "I").uppercase())
            put("order_type", order.optString("order_type", "MARKET").uppercase())
            put("order_price", Math.round(order.optDouble("order_price", 0.0) * 100.0) / 100.0)
            if (order.has("exit_price") && !order.isNull("exit_price")) {
                put("exit_price", Math.round(order.getDouble("exit_price") * 100.0) / 100.0)
            }
            if (order.has("realized_pnl") && !order.isNull("realized_pnl")) {
                put("realized_pnl", Math.round(order.getDouble("realized_pnl") * 100.0) / 100.0)
            }
            put("status", order.optString("status", "FILLED").uppercase())
            put("tag", order.optString("tag", "live-dash"))
            put("raw_json", order.optJSONObject("raw")?.toString() ?: "{}")
        }
        val id = writableDatabase.insertOrThrow("sandbox_orders", null, cv)
        return getSandboxOrder(id.toString())!!
    }

    private fun cursorToOrderJson(c: android.database.Cursor): JSONObject {
        val obj = JSONObject()
        obj.put("id", c.getLong(c.getColumnIndexOrThrow("id")))
        obj.put("order_id", c.getString(c.getColumnIndexOrThrow("order_id")))
        obj.put("mode", c.getString(c.getColumnIndexOrThrow("mode")))
        obj.put("created_at", c.getString(c.getColumnIndexOrThrow("created_at")))
        obj.put("underlying", c.getString(c.getColumnIndexOrThrow("underlying")))
        obj.put("trading_symbol", c.getString(c.getColumnIndexOrThrow("trading_symbol")))
        obj.put("instrument_token", c.getString(c.getColumnIndexOrThrow("instrument_token")))
        obj.put("expiry", c.getString(c.getColumnIndexOrThrow("expiry")))
        obj.put("strike", c.getDouble(c.getColumnIndexOrThrow("strike")))
        obj.put("option_type", c.getString(c.getColumnIndexOrThrow("option_type")))
        obj.put("side", c.getString(c.getColumnIndexOrThrow("side")))
        obj.put("lots", c.getInt(c.getColumnIndexOrThrow("lots")))
        obj.put("lot_size", c.getInt(c.getColumnIndexOrThrow("lot_size")))
        obj.put("quantity", c.getInt(c.getColumnIndexOrThrow("quantity")))
        obj.put("product", c.getString(c.getColumnIndexOrThrow("product")))
        obj.put("order_type", c.getString(c.getColumnIndexOrThrow("order_type")))
        obj.put("order_price", c.getDouble(c.getColumnIndexOrThrow("order_price")))
        val exIdx = c.getColumnIndexOrThrow("exit_price")
        obj.put("exit_price", if (c.isNull(exIdx)) JSONObject.NULL else c.getDouble(exIdx))
        val rpIdx = c.getColumnIndexOrThrow("realized_pnl")
        obj.put("realized_pnl", if (c.isNull(rpIdx)) JSONObject.NULL else c.getDouble(rpIdx))
        obj.put("status", c.getString(c.getColumnIndexOrThrow("status")))
        obj.put("tag", c.getString(c.getColumnIndexOrThrow("tag")))
        return obj
    }

    @Synchronized
    fun listSandboxOrders(limit: Int = 100): List<JSONObject> {
        val out = mutableListOf<JSONObject>()
        readableDatabase.rawQuery("SELECT * FROM sandbox_orders ORDER BY id DESC LIMIT ?", arrayOf(limit.toString())).use { c ->
            while (c.moveToNext()) out.add(cursorToOrderJson(c))
        }
        return out
    }

    @Synchronized
    fun getSandboxOrder(orderId: String): JSONObject? {
        readableDatabase.rawQuery(
            "SELECT * FROM sandbox_orders WHERE order_id = ? OR CAST(id AS TEXT) = ? ORDER BY id DESC LIMIT 1",
            arrayOf(orderId, orderId)
        ).use { c ->
            return if (c.moveToFirst()) cursorToOrderJson(c) else null
        }
    }

    @Synchronized
    fun updateSandboxOrderStatus(
        orderId: String,
        status: String,
        orderPrice: Double? = null,
        exitPrice: Double? = null,
        realizedPnl: Double? = null
    ): JSONObject? {
        val cv = ContentValues().apply {
            put("status", status.uppercase())
            if (orderPrice != null) put("order_price", Math.round(orderPrice * 100.0) / 100.0)
            if (exitPrice != null) put("exit_price", Math.round(exitPrice * 100.0) / 100.0)
            if (realizedPnl != null) put("realized_pnl", Math.round(realizedPnl * 100.0) / 100.0)
        }
        writableDatabase.update("sandbox_orders", cv, "order_id = ? OR CAST(id AS TEXT) = ?", arrayOf(orderId, orderId))
        return getSandboxOrder(orderId)
    }
}
