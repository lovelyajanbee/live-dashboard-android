package com.livedashboard.app

import android.annotation.SuppressLint
import android.content.ClipData
import android.content.ClipboardManager
import android.content.Context
import android.graphics.Typeface
import android.os.Build
import android.os.Bundle
import android.util.Log
import android.webkit.JavascriptInterface
import android.webkit.RenderProcessGoneDetail
import android.webkit.WebResourceRequest
import android.webkit.WebResourceResponse
import android.webkit.WebSettings
import android.webkit.WebView
import android.webkit.WebViewClient
import android.widget.Button
import android.widget.FrameLayout
import android.widget.LinearLayout
import android.widget.ScrollView
import android.widget.TextView
import android.widget.Toast
import androidx.activity.OnBackPressedCallback
import androidx.appcompat.app.AlertDialog
import androidx.appcompat.app.AppCompatActivity
import androidx.core.view.ViewCompat
import androidx.core.view.WindowInsetsCompat
import org.json.JSONObject
import java.io.File
import java.util.concurrent.Executors

class MainActivity : AppCompatActivity() {
    private lateinit var webView: WebView
    private lateinit var router: LocalApiRouter
    private val bridgePool = Executors.newCachedThreadPool()
    @Volatile private var pageLoaded = false

    companion object {
        @Volatile private var crashHandlerInstalled = false
    }

    private fun crashFile(): File = File(filesDir, "last_crash.txt")

    private fun recordCrash(prefix: String, t: Throwable) {
        try {
            val info = buildString {
                appendLine(prefix)
                appendLine("SDK=${Build.VERSION.SDK_INT} MODEL=${Build.MODEL}")
                appendLine(Log.getStackTraceString(t))
            }
            crashFile().writeText(info)
        } catch (_: Throwable) {
        }
    }

    private fun installUncaughtCrashLogger() {
        if (crashHandlerInstalled) return
        crashHandlerInstalled = true
        val prev = Thread.getDefaultUncaughtExceptionHandler()
        Thread.setDefaultUncaughtExceptionHandler { thread, throwable ->
            recordCrash("Uncaught exception on thread ${thread.name}:", throwable)
            prev?.uncaughtException(thread, throwable)
        }
    }

    private fun resetLocalDbAndRestart() {
        try {
            if (::router.isInitialized) router.shutdown()
        } catch (_: Throwable) {
        }
        try {
            deleteDatabase("live_dashboard.db")
            crashFile().delete()
        } catch (_: Throwable) {
        }
        recreate()
    }

    private fun showStartupCrashScreen(trace: String) {
        val pad = (16 * resources.displayMetrics.density).toInt()
        val root = LinearLayout(this).apply {
            orientation = LinearLayout.VERTICAL
            setPadding(pad, pad * 2, pad, pad)
        }
        val title = TextView(this).apply {
            text = "Live Dashboard hit a startup error (v1.2.2)"
            textSize = 18f
            setTypeface(typeface, Typeface.BOLD)
        }
        val btnRow = LinearLayout(this).apply {
            orientation = LinearLayout.HORIZONTAL
            setPadding(0, pad / 2, 0, pad / 2)
        }
        val copyBtn = Button(this).apply {
            text = "Copy Error"
            setOnClickListener {
                val cm = getSystemService(Context.CLIPBOARD_SERVICE) as ClipboardManager
                cm.setPrimaryClip(ClipData.newPlainText("crash", trace))
                Toast.makeText(this@MainActivity, "Error copied", Toast.LENGTH_SHORT).show()
            }
        }
        val resetBtn = Button(this).apply {
            text = "Reset DB & Retry"
            setOnClickListener { resetLocalDbAndRestart() }
        }
        btnRow.addView(copyBtn)
        btnRow.addView(resetBtn)
        val scroll = ScrollView(this)
        val msg = TextView(this).apply {
            text = trace
            textSize = 12f
            typeface = Typeface.MONOSPACE
            setTextIsSelectable(true)
        }
        scroll.addView(msg)
        root.addView(title)
        root.addView(btnRow)
        root.addView(scroll, LinearLayout.LayoutParams(
            LinearLayout.LayoutParams.MATCH_PARENT,
            0,
            1f
        ))
        setContentView(root)
    }

    inner class AndroidBridge {
        @JavascriptInterface
        fun callApi(reqId: Int, method: String, pathWithQuery: String, body: String?) {
            bridgePool.submit {
                val (status, respJson) = try {
                    router.handle(method, pathWithQuery, body ?: "")
                } catch (t: Throwable) {
                    500 to JSONObject().apply {
                        put("ok", false)
                        put("error", "${t.javaClass.simpleName}: ${t.message ?: "Error"}")
                    }.toString()
                }
                val quoted = JSONObject.quote(respJson)
                if (::webView.isInitialized && !isDestroyed && !isFinishing) {
                    webView.post {
                        if (!isDestroyed && !isFinishing) {
                            webView.evaluateJavascript(
                                "window.__androidResolve($reqId, $status, $quoted);",
                                null
                            )
                        }
                    }
                }
            }
        }
    }

    private fun mimeFor(path: String): String = when {
        path.endsWith(".html") -> "text/html"
        path.endsWith(".css") -> "text/css"
        path.endsWith(".js") -> "application/javascript"
        path.endsWith(".json") -> "application/json"
        path.endsWith(".csv") -> "text/csv"
        path.endsWith(".svg") -> "image/svg+xml"
        path.endsWith(".png") -> "image/png"
        else -> "application/octet-stream"
    }

    @SuppressLint("SetJavaScriptEnabled")
    override fun onCreate(savedInstanceState: Bundle?) {
        installUncaughtCrashLogger()
        super.onCreate(savedInstanceState)

        val prevCrash = try {
            val f = crashFile()
            if (f.exists()) f.readText().also { f.delete() } else null
        } catch (_: Throwable) {
            null
        }

        try {
            WebView.setWebContentsDebuggingEnabled(true)
            val container = FrameLayout(this)
            webView = WebView(this)
            container.addView(
                webView,
                FrameLayout.LayoutParams(
                    FrameLayout.LayoutParams.MATCH_PARENT,
                    FrameLayout.LayoutParams.MATCH_PARENT
                )
            )
            setContentView(container)

            router = LocalApiRouter(applicationContext) { jsCall ->
                if (pageLoaded && ::webView.isInitialized && !isDestroyed && !isFinishing) {
                    webView.post {
                        if (pageLoaded && !isDestroyed && !isFinishing) {
                            webView.evaluateJavascript(jsCall, null)
                        }
                    }
                }
            }

            ViewCompat.setOnApplyWindowInsetsListener(container) { v, windowInsets ->
                val insets = windowInsets.getInsets(
                    WindowInsetsCompat.Type.systemBars() or WindowInsetsCompat.Type.displayCutout()
                )
                v.setPadding(insets.left, insets.top, insets.right, insets.bottom)
                WindowInsetsCompat.CONSUMED
            }

            val settings = webView.settings
            settings.javaScriptEnabled = true
            settings.domStorageEnabled = true
            settings.mixedContentMode = WebSettings.MIXED_CONTENT_NEVER_ALLOW
            settings.builtInZoomControls = false

            webView.addJavascriptInterface(AndroidBridge(), "AndroidBridge")
            webView.webViewClient = object : WebViewClient() {
                override fun shouldOverrideUrlLoading(view: WebView, request: WebResourceRequest): Boolean {
                    return request.url.host != "appassets.androidplatform.net"
                }

                override fun onPageFinished(view: WebView, url: String?) {
                    super.onPageFinished(view, url)
                    pageLoaded = true
                    if (::router.isInitialized) router.emitCurrentWsStatus()
                }

                override fun onRenderProcessGone(view: WebView, detail: RenderProcessGoneDetail): Boolean {
                    pageLoaded = false
                    showStartupCrashScreen("WebView render process exited (didCrash=${detail.didCrash()}).")
                    return true
                }

                override fun shouldInterceptRequest(view: WebView, request: WebResourceRequest): WebResourceResponse? {
                    val uri = request.url
                    if (uri.host == "appassets.androidplatform.net") {
                        val p = uri.path ?: "/"
                        val assetPath = when {
                            p == "/" || p == "/index.html" || p == "/www/index.html" -> "www/index.html"
                            p == "/history" || p == "/history.html" || p == "/www/history.html" -> "www/history.html"
                            p.startsWith("/www/") -> p.removePrefix("/")
                            else -> "www/${p.removePrefix("/")}"
                        }
                        if (assetPath.contains("..")) {
                            return WebResourceResponse("text/plain", "utf-8", 403, "Forbidden", emptyMap(), "".byteInputStream())
                        }
                        return try {
                            val stream = assets.open(assetPath)
                            val headers = mapOf("Access-Control-Allow-Origin" to "*")
                            WebResourceResponse(mimeFor(assetPath), "utf-8", 200, "OK", headers, stream)
                        } catch (_: Exception) {
                            WebResourceResponse(
                                "text/plain",
                                "utf-8",
                                404,
                                "Not Found",
                                emptyMap(),
                                "Not Found: $assetPath".byteInputStream()
                            )
                        }
                    }
                    return super.shouldInterceptRequest(view, request)
                }
            }

            onBackPressedDispatcher.addCallback(this, object : OnBackPressedCallback(true) {
                override fun handleOnBackPressed() {
                    if (::webView.isInitialized && webView.canGoBack()) webView.goBack() else finish()
                }
            })

            webView.loadUrl("https://appassets.androidplatform.net/www/index.html")
            router.start()

            if (!prevCrash.isNullOrBlank()) {
                AlertDialog.Builder(this)
                    .setTitle("Previous Crash Captured")
                    .setMessage(prevCrash.take(3000))
                    .setPositiveButton("Continue", null)
                    .setNeutralButton("Copy") { _, _ ->
                        val cm = getSystemService(Context.CLIPBOARD_SERVICE) as ClipboardManager
                        cm.setPrimaryClip(ClipData.newPlainText("crash", prevCrash))
                    }
                    .setNegativeButton("Reset DB") { _, _ -> resetLocalDbAndRestart() }
                    .show()
            }
        } catch (t: Throwable) {
            recordCrash("MainActivity.onCreate failed:", t)
            showStartupCrashScreen(Log.getStackTraceString(t))
        }
    }

    override fun onStart() {
        super.onStart()
        if (::router.isInitialized) router.setWsLifecyclePaused(false)
    }

    override fun onStop() {
        if (::router.isInitialized) router.setWsLifecyclePaused(true)
        super.onStop()
    }

    override fun onDestroy() {
        if (::router.isInitialized) router.shutdown()
        super.onDestroy()
    }
}
