plugins {
    id("com.android.library")
    id("org.jetbrains.kotlin.android")
}

// Package Android native executables and FFI libraries (libaria2c.so, libeasytier_ffi.so)
// from MEDIA_JNI_LIBS (or legacy MEDIA_ARIA_JNI), defaulting to build/full/jniLibs.
val jni = providers.environmentVariable("MEDIA_JNI_LIBS")
    .orElse(providers.environmentVariable("MEDIA_ARIA_JNI"))
    .orElse("../../../build/full/jniLibs")
    .get()
android {
    namespace = "com.github.yuanzhe_99.mygo_mediacore.download.transferhost"
    sourceSets.getByName("main").jniLibs.srcDir(jni)
    packaging.jniLibs.keepDebugSymbols += "**/libaria2c.so"
    packaging.jniLibs.keepDebugSymbols += "**/libeasytier_ffi.so"
}
