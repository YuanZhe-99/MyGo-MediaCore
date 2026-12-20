package com.github.yuanzhe_99.mygo_mediacore.androidhost

import android.Manifest
import android.app.Activity
import android.content.pm.PackageManager
import android.os.Bundle
import android.view.Gravity
import android.view.ViewGroup
import android.widget.Button
import android.widget.FrameLayout
import com.journeyapps.barcodescanner.BarcodeCallback
import com.journeyapps.barcodescanner.BarcodeResult
import com.journeyapps.barcodescanner.DecoratedBarcodeView
import kotlinx.coroutines.CompletableDeferred

internal object QrScanBridge {
    @Volatile
    var pending: CompletableDeferred<String>? = null

    fun finish(value: String) {
        val d = pending
        pending = null
        d?.complete(value)
    }

    fun fail(err: Throwable) {
        val d = pending
        pending = null
        d?.completeExceptionally(err)
    }
}

/**
 * Full-screen camera QR scanner activity for pairing URIs (host scheme).
 * Uses ZXing (Apache-2.0) with no Google Play Services dependency.
 */
class QrScanActivity : Activity() {
    private var barcodeView: DecoratedBarcodeView? = null
    private var delivered = false

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        val root = FrameLayout(this)
        val bv = DecoratedBarcodeView(this).apply {
            setStatusText(intent.getStringExtra("prompt").orEmpty())
            layoutParams = FrameLayout.LayoutParams(
                ViewGroup.LayoutParams.MATCH_PARENT,
                ViewGroup.LayoutParams.MATCH_PARENT,
            )
        }
        val cancelBtn = Button(this).apply {
            text = "Cancel"
            setOnClickListener {
                deliver("")
                finish()
            }
            layoutParams = FrameLayout.LayoutParams(
                ViewGroup.LayoutParams.WRAP_CONTENT,
                ViewGroup.LayoutParams.WRAP_CONTENT,
                Gravity.BOTTOM or Gravity.CENTER_HORIZONTAL,
            ).apply { bottomMargin = 64 }
        }
        root.addView(bv)
        root.addView(cancelBtn)
        setContentView(root)
        barcodeView = bv

        if (checkSelfPermission(Manifest.permission.CAMERA) == PackageManager.PERMISSION_GRANTED) {
            startDecoding()
        } else {
            requestPermissions(arrayOf(Manifest.permission.CAMERA), 9041)
        }
    }

    private fun startDecoding() {
        barcodeView?.decodeSingle(object : BarcodeCallback {
            override fun barcodeResult(result: BarcodeResult?) {
                val txt = result?.text?.trim().orEmpty()
                if (txt.isNotEmpty()) {
                    deliver(txt)
                    finish()
                }
            }
        })
        barcodeView?.resume()
    }

    override fun onRequestPermissionsResult(requestCode: Int, permissions: Array<out String>, grantResults: IntArray) {
        super.onRequestPermissionsResult(requestCode, permissions, grantResults)
        if (requestCode == 9041) {
            if (grantResults.isNotEmpty() && grantResults[0] == PackageManager.PERMISSION_GRANTED) {
                startDecoding()
            } else {
                deliver("")
                finish()
            }
        }
    }

    override fun onResume() {
        super.onResume()
        if (checkSelfPermission(Manifest.permission.CAMERA) == PackageManager.PERMISSION_GRANTED) {
            barcodeView?.resume()
        }
    }

    override fun onPause() {
        barcodeView?.pause()
        super.onPause()
    }

    override fun onDestroy() {
        if (!delivered) {
            QrScanBridge.finish("")
        }
        super.onDestroy()
    }

    private fun deliver(value: String) {
        if (!delivered) {
            delivered = true
            QrScanBridge.finish(value)
        }
    }
}
