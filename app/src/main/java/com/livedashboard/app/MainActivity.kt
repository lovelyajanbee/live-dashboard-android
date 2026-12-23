package com.livedashboard.app

import android.annotation.SuppressLint
import android.net.Uri
import android.os.Bundle
import android.webkit.JavascriptInterface
import android.webkit.WebResourceRequest
import android.webkit.WebResourceResponse
import android.webkit.WebSettings
import android.webkit.WebView
import android.webkit.WebViewClient
import androidx.activity.OnBackPressedCallback
import androidx.appcompat.app.AppCompatActivity
import androidx.webkit.WebViewAssetLoader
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

    @SuppressLint("SetJavaScriptEnabled")
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        router = LocalApiRouter(applicationContext)

        webView = WebView(this)
        setContentView(webView)

        val settings = webView.settings
        settings.javaScriptEnabled = true
        settings.domStorageEnabled = true
        settings.databaseEnabled = true
        settings.mixedContentMode = WebSettings.MIXED_CONTENT_NEVER_ALLOW
        settings.builtInZoomControls = false

        val assetLoader = WebViewAssetLoader.Builder()
            .addPathHandler("/www/", WebViewAssetLoader.AssetsPathHandler(this))
            .build()

        webView.addJavascriptInterface(AndroidBridge(), "AndroidBridge")
        webView.webViewClient = object : WebViewClient() {
            override fun shouldInterceptRequest(view: WebView, request: WebResourceRequest): WebResourceResponse? {
                val uri = request.url
                if (uri.host == "appassets.androidplatform.net") {
                    val p = uri.path ?: "/"
                    val mapped = when {
                        p == "/" || p == "/index.html" -> "/www/index.html"
                        p == "/history" || p == "/history.html" -> "/www/history.html"
                        p.startsWith("/www/") -> p
                        else -> "/www$p"
                    }
                    return assetLoader.shouldInterceptRequest(Uri.parse("https://appassets.androidplatform.net$mapped"))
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

    override fun onDestroy() {
        router.shutdown()
        super.onDestroy()
    }
}
