// The Kotlin of the native module androidhost: an Android library, which mygo
// build adds to the app's Gradle build.
plugins {
    id("com.android.library")
    id("org.jetbrains.kotlin.android")
}

android {
    namespace = "com.github.yuanzhe_99.mygo_mediacore.androidhost"
    packaging.jniLibs.keepDebugSymbols += "**/libeasytier_ffi.so"
}

dependencies {
    implementation("androidx.window:window:1.5.1")
    implementation("androidx.webkit:webkit:1.18.0")
    implementation("androidx.media3:media3-exoplayer:1.11.2")
    implementation("androidx.media3:media3-exoplayer-hls:1.11.2")
    implementation("androidx.media3:media3-ui:1.11.2")
    implementation("com.journeyapps:zxing-android-embedded:4.3.0") { isTransitive = false }
    implementation("com.google.zxing:core:3.6.0")
}
