plugins {
    id("com.android.library")
    id("org.jetbrains.kotlin.android")
}

// A full build can use the module's default output or a writable host directory for cached modules.
val flags = providers.environmentVariable("GOFLAGS").orElse("").get()
val store = Regex("(?:^|[\\s,=])store(?:$|[\\s,])").containsMatchIn(flags)
val jni = providers.environmentVariable("MEDIA_ARIA_JNI").orElse("../../../build/full/jniLibs").get()
android {
    namespace = "com.github.yuanzhe_99.mygo_mediacore.download.transferhost"
    if (store) {
        packaging.jniLibs.excludes += "**/libaria2c.so"
    } else {
        sourceSets.getByName("main").jniLibs.srcDir(jni)
        packaging.jniLibs.keepDebugSymbols += "**/libaria2c.so"
    }
}
