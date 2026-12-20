package com.github.yuanzhe_99.mygo_mediacore.download.transferhost

import android.app.*
import android.content.Context
import android.content.Intent
import android.content.pm.ServiceInfo
import android.net.*
import android.os.*
import android.provider.DocumentsContract
import dev.mygo.Native
import dev.mygo.NativeCloser
import java.io.File
import java.security.MessageDigest
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicReference
import kotlinx.coroutines.*

/** Creates the native bridge for a device-local queue. */
fun makeHost(): Host = DeviceHost()

/** Keeps only live callbacks and pending activity requests, never source URLs. */
private object Transfers {
    val observers = CopyOnWriteArrayList<(Boolean) -> Unit>()
    val start = AtomicReference<CompletableDeferred<Boolean>?>()
    val tree = AtomicReference<CompletableDeferred<Boolean>?>()
    const val PREFS = "media-transfer"
    const val DEST = "export-tree"
    const val CHANNEL = "device-downloads"
}

/** Resolves the private engine and delivers lifecycle changes to the queue. */
private class DeviceHost : Host {
    private val ctx get() = Native.context
    private val net get() = ctx.getSystemService(ConnectivityManager::class.java)

    override fun binary(): String {
        val exe = File(ctx.applicationInfo.nativeLibraryDir, "libaria2c.so")
        return if (exe.isFile && exe.canExecute()) exe.absolutePath else ""
    }

    override fun wiFi(): Boolean {
        val manager = net ?: return false
        val caps = manager.getNetworkCapabilities(manager.activeNetwork) ?: return false
        return caps.hasTransport(NetworkCapabilities.TRANSPORT_WIFI) &&
            !caps.hasTransport(NetworkCapabilities.TRANSPORT_CELLULAR)
    }

    override fun watch(onChange: (Boolean) -> Unit): AutoCloseable {
        val manager = net ?: return NativeCloser {}
        val callback = object : ConnectivityManager.NetworkCallback() {
            override fun onAvailable(network: Network) = onChange(false)
            override fun onCapabilitiesChanged(network: Network, caps: NetworkCapabilities) = onChange(false)
            override fun onLost(network: Network) = onChange(false)
        }
        manager.registerDefaultNetworkCallback(callback)
        Transfers.observers.add(onChange)
        return NativeCloser {
            Transfers.observers.remove(onChange)
            runCatching { manager.unregisterNetworkCallback(callback) }
        }
    }

    override suspend fun foreground(active: Boolean, title: String, text: String): Boolean {
        val intent = Intent(ctx, DownloadForegroundService::class.java)
        if (!active) {
            ctx.stopService(intent)
            return true
        }
        val ready = CompletableDeferred<Boolean>()
        if (!Transfers.start.compareAndSet(null, ready)) return false
        try {
            ctx.startForegroundService(intent.putExtra("title", title).putExtra("text", text))
            return withTimeoutOrNull(4500) { ready.await() } ?: false
        } catch (_: Exception) {
            return false
        } finally {
            Transfers.start.compareAndSet(ready, null)
            if (!ready.isCompleted) ctx.stopService(intent)
        }
    }

    override suspend fun chooseTree(): Boolean {
        val activity = Native.activity ?: return false
        val choice = CompletableDeferred<Boolean>()
        if (!Transfers.tree.compareAndSet(null, choice)) return false
        try {
            withContext(Dispatchers.Main) { activity.startActivity(Intent(activity, ArchiveTreeActivity::class.java)) }
            return choice.await()
        } finally {
            Transfers.tree.compareAndSet(choice, null)
        }
    }

    override suspend fun archive(source: String): Boolean = withContext(Dispatchers.IO) {
        val file = File(source).canonicalFile
        if (!file.isFile || !file.toPath().startsWith(ctx.filesDir.canonicalFile.toPath())) return@withContext false
        val raw = ctx.getSharedPreferences(Transfers.PREFS, Context.MODE_PRIVATE).getString(Transfers.DEST, null)
            ?: return@withContext false
        val tree = Uri.parse(raw)
        val parent = DocumentsContract.buildDocumentUriUsingTree(tree, DocumentsContract.getTreeDocumentId(tree))
        val resolver = ctx.contentResolver
        val out = DocumentsContract.createDocument(resolver, parent, "application/octet-stream", file.name)
            ?: return@withContext false
        var valid = false
        try {
            val expected = MessageDigest.getInstance("SHA-256")
            file.inputStream().use { input ->
                val stream = resolver.openOutputStream(out, "w") ?: return@withContext false
                stream.use { sink ->
                    val buf = ByteArray(131072)
                    while (true) {
                        ensureActive()
                        val n = input.read(buf)
                        if (n < 0) break
                        expected.update(buf, 0, n)
                        sink.write(buf, 0, n)
                    }
                }
            }
            val actual = MessageDigest.getInstance("SHA-256")
            val input = resolver.openInputStream(out) ?: return@withContext false
            input.use {
                val buf = ByteArray(131072)
                while (true) {
                    ensureActive()
                    val n = it.read(buf)
                    if (n < 0) break
                    actual.update(buf, 0, n)
                }
            }
            valid = MessageDigest.isEqual(expected.digest(), actual.digest())
            valid
        } finally {
            if (!valid) runCatching { DocumentsContract.deleteDocument(resolver, out) }
        }
    }
}

/** Owns the generic notification during actual mobile transfers and releases it on timeout. */
class DownloadForegroundService : Service() {
    override fun onBind(intent: Intent?): IBinder? = null

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        val ready = Transfers.start.get()
        if (ready == null || intent == null) {
            stopSelf(startId)
            return START_NOT_STICKY
        }
        try {
            val title = intent.getStringExtra("title").orEmpty().ifBlank { applicationInfo.loadLabel(packageManager).toString() }
            val manager = getSystemService(NotificationManager::class.java)!!
            manager.createNotificationChannel(NotificationChannel(Transfers.CHANNEL, title, NotificationManager.IMPORTANCE_LOW))
            val notification = Notification.Builder(this, Transfers.CHANNEL)
                .setSmallIcon(android.R.drawable.stat_sys_download)
                .setContentTitle(title).setContentText(intent.getStringExtra("text"))
                .setOngoing(true).setOnlyAlertOnce(true).setVisibility(Notification.VISIBILITY_PRIVATE)
            packageManager.getLaunchIntentForPackage(packageName)?.let {
                notification.setContentIntent(PendingIntent.getActivity(this, 0, it, PendingIntent.FLAG_IMMUTABLE))
            }
            if (Build.VERSION.SDK_INT >= 29) {
                startForeground(4097, notification.build(), ServiceInfo.FOREGROUND_SERVICE_TYPE_DATA_SYNC)
            } else startForeground(4097, notification.build())
            ready.complete(true)
        } catch (_: Exception) {
            ready.complete(false)
            stopSelf(startId)
        }
        return START_NOT_STICKY
    }

    override fun onTimeout(startId: Int, fgsType: Int) {
        stopForeground(STOP_FOREGROUND_REMOVE)
        stopSelf()
        Transfers.observers.forEach { it(true) }
    }
}

/** Persists the user's SAF grant. The app never resolves a provider URI to a raw path. */
class ArchiveTreeActivity : Activity() {
    @Suppress("DEPRECATION")
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        if (Transfers.tree.get() == null) { finish(); return }
        if (savedInstanceState != null) return
        try {
            startActivityForResult(Intent(Intent.ACTION_OPEN_DOCUMENT_TREE).addFlags(
                Intent.FLAG_GRANT_READ_URI_PERMISSION or Intent.FLAG_GRANT_WRITE_URI_PERMISSION or
                    Intent.FLAG_GRANT_PERSISTABLE_URI_PERMISSION or Intent.FLAG_GRANT_PREFIX_URI_PERMISSION), 1)
        } catch (_: Exception) {
            Transfers.tree.get()?.complete(false)
            finish()
        }
    }

    @Deprecated("Platform callback")
    override fun onActivityResult(requestCode: Int, resultCode: Int, data: Intent?) {
        val uri = data?.data
        val granted = resultCode == RESULT_OK && requestCode == 1 && uri != null && runCatching {
            val flags = Intent.FLAG_GRANT_READ_URI_PERMISSION or Intent.FLAG_GRANT_WRITE_URI_PERMISSION
            contentResolver.takePersistableUriPermission(uri, flags)
            val prefs = getSharedPreferences(Transfers.PREFS, MODE_PRIVATE)
            val old = prefs.getString(Transfers.DEST, null)
            val saved = prefs.edit().putString(Transfers.DEST, uri.toString()).commit()
            if (saved && old != null && old != uri.toString()) {
                runCatching { contentResolver.releasePersistableUriPermission(Uri.parse(old), flags) }
            }
            saved
        }.getOrDefault(false)
        Transfers.tree.get()?.complete(granted)
        finish()
    }
}
