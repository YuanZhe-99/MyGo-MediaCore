# Third-party notices

MyGo v1.0.0-beta.20 (MIT), modernc.org/sqlite (BSD-3-Clause). Go and its standard library are distributed under the BSD 3-Clause license. The maintenance skill comes from MyGo. The documentation checker is adapted from the maintainer's own implementation.

[golang.org/x/net](https://github.com/golang/net/blob/v0.65.0/LICENSE) and [golang.org/x/image](https://github.com/golang/image/blob/v0.49.0/LICENSE) are distributed under BSD-3-Clause. Copyright 2009 The Go Authors. Retain their copyright, license conditions and disclaimer in source and binary distributions.

The reusable media implementation by YuanZhe-99 remains under AGPL-3.0-only. AndroidX Media3 1.11.2, AndroidX Window 1.5.1, AndroidX WebKit 1.18.0, ZXing Android Embedded 4.3.0 and ZXing Core 3.6.0 use [Apache-2.0](https://www.apache.org/licenses/LICENSE-2.0). Redistributors must include the license and applicable notices. FFmpeg and ffprobe are external runtime tools.

## Optional download programs

[aria2 1.37.0](https://github.com/aria2/aria2/releases/tag/release-1.37.0) is an independent executable by Tatsuhiro Tsujikawa and contributors. Its source is licensed GPL-2.0-or-later, with OpenSSL linking exceptions as stated in the individual source files. The Android build links [OpenSSL 3.5.10](https://github.com/openssl/openssl/releases/tag/openssl-3.5.10) under Apache-2.0 and [zlib 1.3.1](https://github.com/madler/zlib/releases/tag/v1.3.1) under the zlib license. Preserve the copyright, license and exception texts and make complete corresponding source with build scripts available alongside binary distributions. See `tools/build_android_aria2.sh` for archive digests and build flags. No prebuilt engine is committed here.

Desktop installation downloads a separate [Motrix aria2 build](https://github.com/motrixapp/aria2/releases/tag/v1.37.0-motrix.30) at the user's request. An optional refresh reads [ngosang/trackerslist](https://github.com/ngosang/trackerslist) over HTTPS. No tracker list archive is bundled.

Optional desktop FFmpeg installation (`ffmpegbin.Install`) downloads separate checksum-verified GPL-3.0 FFmpeg 9.1 executables at the user's explicit request from [FFmpeg-Builds](https://github.com/FFmpeg-Builds/FFmpeg-Builds) (Windows/Linux) and [Martin Riedl FFmpeg Builds](https://ffmpeg.martin-riedl.de/) (macOS) into the user's private `<dataDir>/bin`. No FFmpeg binary is bundled or redistributed in desktop releases. Archive decompression for `.tar.xz` uses `github.com/ulikunitz/xz` (BSD-3-Clause).

Optional standalone overlay networking uses official [EasyTier v2.7.2](https://github.com/EasyTier/EasyTier/releases/tag/v2.7.2) (**LGPL-3.0-or-later**):
- **Desktop (`MyGo-Network/etcores`)**: Downloads separate checksum-verified `easytier-core` and `easytier-cli` executables on demand into the shared per-user MyGo core cache only when a desktop user enables a standalone EasyTier profile that is not already handled by `EasyTier MyGo`. No EasyTier binary is committed or bundled in source or desktop releases.
- **Android (`tools/build_android_easytier.sh`)**: Compiles the 16 KB page-aligned `libeasytier_ffi.so` shared library from pinned EasyTier `v2.7.2` source for dynamic `dlopen` loading inside unified Android builds. No prebuilt binary is committed here; Android binary distributions bundling `libeasytier_ffi.so` must preserve EasyTier's copyright and LGPL-3.0-or-later notices and make complete corresponding source and build scripts available.

## MyGo

MIT License

Copyright (c) 2026 MyGo contributors

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.

## MyGo-UI, MyGo-Network & MyGo-Helper

MIT License

Copyright (c) 2026 YuanZhe-99

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.

## Go libraries

Copyright 2009 The Go Authors.

Redistribution and use in source and binary forms, with or without
modification, are permitted provided that the following conditions are
met:

   * Redistributions of source code must retain the above copyright
notice, this list of conditions and the following disclaimer.
   * Redistributions in binary form must reproduce the above
copyright notice, this list of conditions and the following disclaimer
in the documentation and/or other materials provided with the
distribution.
   * Neither the name of Google LLC nor the names of its
contributors may be used to endorse or promote products derived from
this software without specific prior written permission.

THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS
"AS IS" AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT
LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR
A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT
OWNER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL,
SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT
LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE,
DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY
THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
(INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.

## fsnotify

The `watcher` package directly depends on `github.com/fsnotify/fsnotify` v1.10.1 (BSD-3-Clause) for filesystem events. The following text is from its `LICENSE` file.

```text
Copyright © 2012 The Go Authors. All rights reserved.
Copyright © fsnotify Authors. All rights reserved.

Redistribution and use in source and binary forms, with or without modification,
are permitted provided that the following conditions are met:

* Redistributions of source code must retain the above copyright notice, this
  list of conditions and the following disclaimer.
* Redistributions in binary form must reproduce the above copyright notice, this
  list of conditions and the following disclaimer in the documentation and/or
  other materials provided with the distribution.
* Neither the name of Google Inc. nor the names of its contributors may be used
  to endorse or promote products derived from this software without specific
  prior written permission.

THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND
ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT OWNER OR CONTRIBUTORS BE LIABLE FOR
ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES
(INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES;
LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON
ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
(INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS
SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
```

## modernc.org/sqlite

Copyright (c) 2017 The Sqlite Authors. All rights reserved.

Redistribution and use in source and binary forms, with or without
modification, are permitted provided that the following conditions are met:

1. Redistributions of source code must retain the above copyright notice, this
list of conditions and the following disclaimer.

2. Redistributions in binary form must reproduce the above copyright notice,
this list of conditions and the following disclaimer in the documentation
and/or other materials provided with the distribution.

3. Neither the name of the copyright holder nor the names of its contributors
may be used to endorse or promote products derived from this software without
specific prior written permission.

THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND
ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE
FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL
DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR
SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER
CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY,
OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
