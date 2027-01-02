package com.github.yuanzhe_99.mygo_mediacore.androidhost

import android.annotation.SuppressLint
import android.content.Context
import android.net.Uri
import android.os.Handler
import android.os.Looper
import android.view.View
import android.webkit.RenderProcessGoneDetail
import android.webkit.WebResourceError
import android.webkit.WebResourceRequest
import android.webkit.WebResourceResponse
import android.webkit.WebSettings
import android.webkit.WebView
import android.webkit.WebViewClient
import android.widget.FrameLayout
import androidx.webkit.CookieManagerCompat
import androidx.webkit.ProfileStore
import androidx.webkit.WebStorageCompat
import androidx.webkit.WebViewCompat
import androidx.webkit.WebViewFeature
import dev.mygo.Native
import dev.mygo.NativeUnsupportedException
import java.util.UUID
import org.json.JSONObject

/** Creates one view on the Android main thread. Never navigate using the default profile. */
fun makeSiteView(): SiteView {
    if (!WebViewFeature.isFeatureSupported(WebViewFeature.MULTI_PROFILE) ||
        !WebViewFeature.isFeatureSupported(WebViewFeature.DELETE_BROWSING_DATA)) {
        throw NativeUnsupportedException()
    }
    return AndroidSiteView(Native.activity ?: Native.context)
}

/** Owns only this module's randomly named profiles. Deletion may finish asynchronously. */
private object SiteProfiles {
    private const val prefix = "mediacore-site-"
    private var initialized = false

    fun assign(view: WebView): String {
        if (!initialized) {
            // Sweep before any profile is loaded. Chromium can keep loaded profiles until exit.
            for (name in ProfileStore.getInstance().allProfileNames) {
                if (name.startsWith(prefix) && runCatching { UUID.fromString(name.removePrefix(prefix)) }.isSuccess) {
                    retire(name)
                }
            }
            initialized = true
        }
        val name = prefix + UUID.randomUUID()
        WebViewCompat.setProfile(view, name)
        return name
    }

    fun retire(name: String) {
        try {
            ProfileStore.getInstance().deleteProfile(name)
        } catch (_: IllegalStateException) {
            // Retry at the next process start. The name is never reused.
        }
    }
}

/** Hosts an untrusted HTTPS page without a JavaScript bridge, file access or popup windows. */
@SuppressLint("SetJavaScriptEnabled")
private class AndroidSiteView(context: Context) : FrameLayout(context), SiteView {
    private val handler = Handler(Looper.getMainLooper())
    private val browser = WebView(context)
    private val profile = try {
        SiteProfiles.assign(browser)
    } catch (e: Exception) {
        browser.destroy()
        throw NativeUnsupportedException()
    }
    private val storage = WebViewCompat.getProfile(browser).webStorage
    private var receive: ((SiteDocument) -> Unit)? = null
    private var started = false
    private var closed = false
    private var generation = 0
    private var verificationAddress: String? = null
    private var verificationDomains = emptyList<String>()
    private var idle = false
    private var status = 0L
    private var pendingRead: ((String?) -> Unit)? = null

    override fun watchPage(onPage: (SiteDocument) -> Unit): AutoCloseable {
        receive = onPage
        return AutoCloseable { if (receive === onPage) receive = null }
    }

    override fun verificationCookies(): List<String> {
        val address = checkNotNull(verificationAddress)
        check(!closed && WebViewFeature.isFeatureSupported(WebViewFeature.GET_COOKIE_INFO))
        return CookieManagerCompat.getCookieInfo(WebViewCompat.getProfile(browser).cookieManager, address)
    }

    /** Reuses the visible profile for a single user-approved same-origin metadata request. */
    override fun readVerification(address: String, script: String, onRead: (SiteDocument) -> Unit): AutoCloseable {
        val origin = Uri.parse(checkNotNull(verificationAddress))
        val target = Uri.parse(address)
        require(!closed && pendingRead == null && target.scheme == "https" &&
            target.encodedAuthority == origin.encodedAuthority && target.fragment == null)
        val read: (String?) -> Unit = { url ->
            // Do not read an account or confirmation page as item metadata.
            if (url == null) {
                onRead(SiteDocument("", "", 0, true, ""))
            } else if (url.substringBefore('#') != address) {
                // An allowed redirect can need another user action. Return no
                // page content or private redirect parameters to the caller.
                onRead(SiteDocument("", "", 0, false, ""))
            } else snapshot(url, script, generation, status, 0, onRead)
        }
        idle = false
        pendingRead = read
        if (browser.url == address && browser.progress == 100) read(address)
        else browser.loadUrl(address)
        return AutoCloseable {
            if (pendingRead === read) {
                pendingRead = null
                generation++
                if (!closed) browser.stopLoading()
            }
        }
    }

    /** Unloads scripts and item data without exporting any cookies to the host. */
    override fun idleVerification() {
        check(!closed && verificationAddress != null && pendingRead == null)
        idle = true
        generation++
        browser.stopLoading()
        browser.loadUrl("about:blank")
    }

    /** Applies first-party navigation only to the user's visible verification surface. */
    override fun loadVerification(address: String, domains: List<String>) {
        require(!closed && !started)
        verificationDomains = domains.toList()
        load(address, "", false, emptyList())
    }

    override fun load(address: String, script: String, document: Boolean, cookies: List<String>) {
        val origin = Uri.parse(address)
        val host = requireNotNull(origin.host)
        fun allowed(uri: Uri): Boolean {
            if (uri.scheme != "https") return false
            val authority = uri.encodedAuthority ?: return false
            if (authority == host) return true
            if (verificationAddress == null || verificationDomains.isEmpty()) return false
            val name = authority.removeSuffix(":443").lowercase()
            if (name.length > 253 || !name.split('.').all { it.matches(Regex("[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")) }) return false
            return verificationDomains.any { name == it || name.endsWith(".$it") }
        }
        require(!closed && !started && origin.scheme == "https" && origin.encodedAuthority == host)
        started = true
        if (!document && script.isEmpty()) verificationAddress = address
        if (document && cookies.isNotEmpty()) {
            val jar = WebViewCompat.getProfile(browser).cookieManager
            cookies.forEach { jar.setCookie(address, it) }
        }
        browser.settings.apply {
            allowFileAccess = false
            allowContentAccess = false
            mixedContentMode = WebSettings.MIXED_CONTENT_NEVER_ALLOW
            javaScriptCanOpenWindowsAutomatically = false
            setSupportMultipleWindows(true) // No WebChromeClient to create a child window.
            mediaPlaybackRequiresUserGesture = true
            cacheMode = WebSettings.LOAD_NO_CACHE
            blockNetworkImage = document
            domStorageEnabled = true
            javaScriptEnabled = true
        }
        browser.importantForAutofill = View.IMPORTANT_FOR_AUTOFILL_NO_EXCLUDE_DESCENDANTS
        browser.setDownloadListener { _, _, _, _, _ -> }
        val preload = !document && script.isNotEmpty() && WebViewFeature.isFeatureSupported(WebViewFeature.DOCUMENT_START_SCRIPT)
        browser.webViewClient = object : WebViewClient() {
            override fun shouldOverrideUrlLoading(view: WebView, request: WebResourceRequest): Boolean {
                if (request.isForMainFrame && idle) return request.url.toString() != "about:blank"
                if (!request.isForMainFrame || allowed(request.url)) return false
                pendingRead?.invoke(null)
                return true
            }

            override fun shouldInterceptRequest(view: WebView, request: WebResourceRequest): WebResourceResponse? {
                if (request.isForMainFrame && !allowed(request.url)) {
                    return WebResourceResponse("text/plain", "UTF-8", null)
                }
                return null
            }

            override fun onPageStarted(view: WebView, url: String, icon: android.graphics.Bitmap?) {
                if (verificationAddress != null && url == "about:blank") return
                if (idle) { view.stopLoading(); return }
                generation++
                status = 0
                if (!allowed(Uri.parse(url))) {
                    view.stopLoading()
                    fail()
                } else if (!document && script.isNotEmpty()) {
                    receive?.invoke(SiteDocument(url.substringBefore('#'), "", 0, false, ""))
                }
            }

            override fun onReceivedError(view: WebView, request: WebResourceRequest, error: WebResourceError) {
                if (request.isForMainFrame) fail()
            }

            override fun onReceivedHttpError(view: WebView, request: WebResourceRequest, error: WebResourceResponse) {
                if (request.isForMainFrame) status = error.statusCode.toLong()
            }

            override fun onRenderProcessGone(view: WebView, detail: RenderProcessGoneDetail): Boolean {
                if (!closed) receive?.invoke(SiteDocument("", "", 0, true, ""))
                close()
                return true
            }

            override fun onPageFinished(view: WebView, url: String) {
                if (verificationAddress != null && url == "about:blank") {
                    if (idle) view.clearHistory()
                    return
                }
                if (idle) return
                if (closed || view.url != url || !allowed(Uri.parse(url))) return
                if (pendingRead != null) pendingRead?.invoke(url)
                else if (document) snapshot(url, script, generation, status, 0, receive)
                else if (script.isNotEmpty()) {
                    if (!preload) view.evaluateJavascript(script, null)
                    val page = generation
                    view.evaluateJavascript("({lang:document.documentElement.lang})") { raw ->
                        if (!closed && generation == page && view.url == url) {
                            val language = runCatching { JSONObject(raw).optString("lang") }.getOrDefault("")
                            receive?.invoke(SiteDocument(url.substringBefore('#'), "", status, false, language))
                        }
                    }
                }
            }
        }
        if (!document) {
            if (preload) {
                WebViewCompat.addDocumentStartJavaScript(browser, script, setOf("https://$host"))
            }
            addView(browser, LayoutParams(LayoutParams.MATCH_PARENT, LayoutParams.MATCH_PARENT))
        }
        browser.loadUrl(address)
    }

    /** Reads the same bounded snapshot as desktop, rejecting results from a previous navigation. */
    private fun snapshot(url: String, script: String, page: Int, status: Long, attempt: Int, deliver: ((SiteDocument) -> Unit)?) {
        if (closed || generation != page || browser.url != url) return
        val expression = if (pendingRead == null) "$script(${attempt >= 25})"
            else "location.href === ${JSONObject.quote(url)} ? $script(true) : null"
        browser.evaluateJavascript(expression) { raw ->
            if (closed || generation != page || browser.url != url) return@evaluateJavascript
            if (raw == "false" && attempt < 25) {
                handler.postDelayed({ snapshot(url, script, page, status, attempt + 1, deliver) }, 100)
                return@evaluateJavascript
            }
            val result = runCatching { JSONObject(raw) }.getOrNull()
            val html = result?.opt("html") as? String
            if (html == null || html.toByteArray().size > 4 * 1024 * 1024) {
                fail()
                return@evaluateJavascript
            }
            deliver?.invoke(SiteDocument(url, html, if (status > 0) status else result.optLong("status"), false, ""))
        }
    }

    private fun fail() {
        if (closed) return
        // A failed recheck belongs to its request. The interactive profile can
        // still be used for a retry unless the renderer itself has gone away.
        val read = pendingRead
        if (read != null) read(null) else receive?.invoke(SiteDocument("", "", 0, true, ""))
    }

    override fun close() {
        if (closed) return
        closed = true
        pendingRead = null
        receive = null
        handler.removeCallbacksAndMessages(null)
        removeView(browser)
        browser.destroy()
        // Clear data even when the provider refuses to delete an in-memory profile.
        val name = profile
        WebStorageCompat.deleteBrowsingData(storage) { SiteProfiles.retire(name) }
    }
}
