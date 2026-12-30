package com.livedashboard.app

import android.annotation.SuppressLint
import android.os.Bundle
import android.webkit.JavascriptInterface
import android.webkit.WebResourceRequest
import android.webkit.WebResourceResponse
import android.webkit.WebSettings
import android.webkit.WebView
import android.webkit.WebViewClient
import android.widget.FrameLayout
import androidx.activity.OnBackPressedCallback
import androidx.appcompat.app.AppCompatActivity
import androidx.core.view.ViewCompat
import androidx.core.view.WindowInsetsCompat
import org.json.JSONObject
import java.util.concurrent.Executors

class MainActivity : AppCompatActivity() {
    private lateinit var webView: WebView
    private lateinit var router: LocalApiRouter
    private val bridgePool = Executors.newCachedThreadPool()

    inner class AndroidBridge {
        @JavascriptInterface
        fun callApi(reqId: Int, method: String, pathWithQuery: String, body: String?) {
            bridgePool.submit {
                val (status, respJson) = router.handle(method, pathWithQuery, body ?: "")
                val quoted = JSONObject.quote(respJson)
                webView.post {
                    webView.evaluateJavascript(
                        "window.__androidResolve($reqId, $status, $quoted);",
                        null
                    )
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
        super.onCreate(savedInstanceState)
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
            if (::webView.isInitialized && !isDestroyed) {
                webView.post {
                    if (!isDestroyed) webView.evaluateJavascript(jsCall, null)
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
                if (webView.canGoBack()) webView.goBack() else finish()
            }
        })

        webView.loadUrl("https://appassets.androidplatform.net/www/index.html")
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
