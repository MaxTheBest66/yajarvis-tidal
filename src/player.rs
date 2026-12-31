use crate::tidal::{StreamPlan, TidalClient, Track};
use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
use futures_util::StreamExt;
use jarvis_plugin_sdk::{Value, json, process::HostLink};
use reqwest::Client;
use std::{
    io::{self, Cursor, Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    process::Stdio,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use symphonia::core::{
    audio::SampleBuffer,
    codecs::{CODEC_TYPE_NULL, DecoderOptions},
    errors::Error as SymError,
    formats::{FormatOptions, SeekMode, SeekTo},
    io::{MediaSource, MediaSourceStream},
    meta::MetadataOptions,
    probe::Hint,
    units::Time,
};
use tokio::{
    io::AsyncWriteExt,
    process::{Child, ChildStdin, Command},
    sync::{Notify, mpsc},
};

const TARGET_RATE: u32 = 48_000;
/// 80 ms @ 48 kHz = 4 exact ALSA periods (960 frames) = 15,360 bytes = 20,480 base64 chars (< 30,720 limit).
const CHUNK_FRAMES: usize = 3840;
const CHUNK_SAMPLES: usize = CHUNK_FRAMES * 2;
const BYTES_PER_SEC: f64 = (TARGET_RATE as usize * 4) as f64;
/// 20 chunks * 80 ms = 1.6 s decoded jitter buffer (~614 KB max RAM).
const PCM_CHANNEL_CAP: usize = 20;
const PREBUFFER_CHUNKS: usize = 3;
/// Keep ALSA pipe comfortably ahead without overflowing the 64 KB pipe buffer.
const LEAD: Duration = Duration::from_millis(320);
const FADE_IN_FRAMES: u64 = 3840; // 80 ms gentle sine fade-in
const HEADER_CACHE_MAX: usize = 64 * 1024;
const DEFAULT_PATH: &str = "/opt/sbin:/opt/bin:/usr/sbin:/usr/bin:/sbin:/bin";

#[derive(Clone)]
struct CancelToken {
    flag: Arc<AtomicBool>,
    notify: Arc<Notify>,
}

impl CancelToken {
    fn new() -> Self {
        Self {
            flag: Arc::new(AtomicBool::new(false)),
            notify: Arc::new(Notify::new()),
        }
    }

    fn is_cancelled(&self) -> bool {
        self.flag.load(Ordering::Acquire)
    }

    fn cancel(&self) {
        self.flag.store(true, Ordering::Release);
        self.notify.notify_waiters();
    }

    async fn cancelled(&self) {
        if self.is_cancelled() {
            return;
        }
        let fut = self.notify.notified();
        tokio::pin!(fut);
        fut.as_mut().enable();
        if self.is_cancelled() {
            return;
        }
        fut.await;
    }
}

/// Streaming linear resampler from `src_rate` to 48 kHz stereo.
struct Resampler {
    prev_rate: u32,
    prev_l: f32,
    prev_r: f32,
    has_prev: bool,
    pos: f64,
}

impl Default for Resampler {
    fn default() -> Self {
        Self {
            prev_rate: 0,
            prev_l: 0.0,
            prev_r: 0.0,
            has_prev: false,
            pos: 0.0,
        }
    }
}

impl Resampler {
    fn push_stereo(&mut self, src_rate: u32, samples: &[(f32, f32)], out: &mut Vec<(f32, f32)>) {
        out.clear();
        if samples.is_empty() || src_rate == 0 {
            return;
        }
        if src_rate == TARGET_RATE {
            self.prev_rate = src_rate;
            out.extend_from_slice(samples);
            if let Some(&(l, r)) = samples.last() {
                self.prev_l = l;
                self.prev_r = r;
                self.has_prev = true;
            }
            self.pos = 0.0;
            return;
        }
        if self.prev_rate != src_rate {
            self.prev_rate = src_rate;
            self.pos = 0.0;
            if !self.has_prev {
                self.prev_l = samples[0].0;
                self.prev_r = samples[0].1;
                self.has_prev = true;
            }
        }
        let step = src_rate as f64 / TARGET_RATE as f64;
        let len = samples.len();
        let mut p = self.pos;
        while p < len as f64 {
            let idx = p.floor() as isize;
            let frac = (p - idx as f64) as f32;
            let (l0, r0) = if idx <= 0 {
                if self.has_prev && idx < 0 {
                    (self.prev_l, self.prev_r)
                } else {
                    samples[0]
                }
            } else {
                samples[(idx as usize).min(len - 1)]
            };
            let next_idx = idx + 1;
            let (l1, r1) = if next_idx <= 0 {
                samples[0]
            } else if (next_idx as usize) < len {
                samples[next_idx as usize]
            } else {
                break;
            };
            out.push((l0 + (l1 - l0) * frac, r0 + (r1 - r0) * frac));
            p += step;
        }
        self.pos = p - len as f64;
        if let Some(&(l, r)) = samples.last() {
            self.prev_l = l;
            self.prev_r = r;
            self.has_prev = true;
        }
    }
}

type ByteStream = std::pin::Pin<Box<dyn futures_util::Stream<Item = reqwest::Result<bytes::Bytes>> + Send>>;

/// Low-RAM seekable HTTP MediaSource for symphonia with instant cancellation,
/// 64 KB header cache (avoids extra HTTPS reconnects during MP4/FLAC probing),
/// expired URL refresh on 401/403, premature EOF recovery, and 5x retry.
struct HttpSeekableSource {
    rt: tokio::runtime::Handle,
    client: Client,
    tidal: Arc<TidalClient>,
    track_id: String,
    quality: String,
    url: String,
    url_refreshed: bool,
    cancel: CancelToken,
    pos: u64,
    total_len: Option<u64>,
    seekable: bool,
    report_seekable: bool,
    stream: Mutex<Option<ByteStream>>,
    buf: Vec<u8>,
    buf_pos: usize,
    head_cache: Vec<u8>,
}

impl HttpSeekableSource {
    fn open(
        rt: tokio::runtime::Handle,
        client: Client,
        tidal: Arc<TidalClient>,
        track_id: String,
        quality: String,
        url: String,
        cancel: CancelToken,
        report_seekable: bool,
    ) -> io::Result<Self> {
        let mut src = Self {
            rt,
            client,
            tidal,
            track_id,
            quality,
            url,
            url_refreshed: false,
            cancel,
            pos: 0,
            total_len: None,
            seekable: false,
            report_seekable,
            stream: Mutex::new(None),
            buf: Vec::new(),
            buf_pos: 0,
            head_cache: Vec::new(),
        };
        src.connect_at(0)?;
        Ok(src)
    }

    fn connect_at(&mut self, offset: u64) -> io::Result<()> {
        if self.cancel.is_cancelled() {
            return Err(io::Error::new(io::ErrorKind::Interrupted, "cancelled"));
        }
        *self.stream.lock().unwrap() = None;
        self.buf.clear();
        self.buf_pos = 0;

        let mut last_err = io::Error::other("HTTP stream open failed");
        for attempt in 0..4u8 {
            if self.cancel.is_cancelled() {
                return Err(io::Error::new(io::ErrorKind::Interrupted, "cancelled"));
            }
            if attempt > 0 {
                let backoff = Duration::from_millis(250 * (1 << (attempt - 1).min(3)));
                let cancelled = self.rt.block_on(async {
                    tokio::select! {
                        biased;
                        _ = self.cancel.cancelled() => true,
                        _ = tokio::time::sleep(backoff) => false,
                    }
                });
                if cancelled {
                    return Err(io::Error::new(io::ErrorKind::Interrupted, "cancelled"));
                }
            }

            let client = self.client.clone();
            let url = self.url.clone();
            let cancel = self.cancel.clone();
            let res = self.rt.block_on(async move {
                let req = client.get(&url).header("Range", format!("bytes={offset}-"));
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => Err(io::Error::new(io::ErrorKind::Interrupted, "cancelled")),
                    r = tokio::time::timeout(Duration::from_secs(10), req.send()) => match r {
                        Ok(Ok(resp)) => Ok(resp),
                        Ok(Err(e)) => Err(io::Error::other(format!("HTTP stream: {e}"))),
                        Err(_) => Err(io::Error::new(io::ErrorKind::TimedOut, "HTTP stream connect timeout (10s)")),
                    },
                }
            });

            let resp = match res {
                Ok(r) => r,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => return Err(e),
                Err(e) => {
                    last_err = e;
                    continue;
                }
            };

            let status = resp.status().as_u16();
            if (status == 401 || status == 403) && !self.url_refreshed {
                self.url_refreshed = true;
                let tidal = self.tidal.clone();
                let track_id = self.track_id.clone();
                let quality = self.quality.clone();
                let cancel = self.cancel.clone();
                let refreshed = self.rt.block_on(async move {
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => Err("cancelled".to_string()),
                        r = tokio::time::timeout(Duration::from_secs(10), tidal.get_stream_plan_fresh(&track_id, &quality)) => {
                            r.map_err(|_| "timeout".to_string())?
                        }
                    }
                });
                match refreshed {
                    Ok(StreamPlan::DirectUrl { url: new_url, .. }) => {
                        eprintln!("tidal: refreshed expired stream URL for track {}", self.track_id);
                        self.url = new_url;
                        last_err = io::Error::other(format!("HTTP stream status {status}"));
                        continue;
                    }
                    Err(e) if e == "cancelled" => {
                        return Err(io::Error::new(io::ErrorKind::Interrupted, "cancelled"));
                    }
                    _ => {}
                }
            }
            if status != 200 && status != 206 {
                last_err = io::Error::other(format!("HTTP stream status {status}"));
                if status >= 500 {
                    continue;
                }
                return Err(last_err);
            }

            if status == 206 {
                self.seekable = true;
                if let Some(cr) = resp.headers().get("content-range").and_then(|v| v.to_str().ok())
                    && let Some((_, total_s)) = cr.rsplit_once('/')
                    && let Ok(total) = total_s.trim().parse::<u64>()
                {
                    self.total_len = Some(total);
                }
            } else {
                let accept_ranges = resp
                    .headers()
                    .get("accept-ranges")
                    .and_then(|v| v.to_str().ok())
                    .is_some_and(|v| v.to_lowercase().contains("bytes"));
                if accept_ranges {
                    self.seekable = true;
                }
                if offset == 0
                    && let Some(cl) = resp.content_length()
                {
                    self.total_len = Some(cl);
                }
                if offset > 0 {
                    if offset > 256 * 1024 {
                        return Err(io::Error::other("HTTP 200 ignored Range header"));
                    }
                    let mut stream: ByteStream = Box::pin(resp.bytes_stream());
                    let cancel = self.cancel.clone();
                    let drain_res = self.rt.block_on(async move {
                        let mut skip = offset as usize;
                        while skip > 0 {
                            let item = tokio::select! {
                                biased;
                                _ = cancel.cancelled() => {
                                    return Err(io::Error::new(io::ErrorKind::Interrupted, "cancelled"));
                                }
                                next = tokio::time::timeout(Duration::from_secs(10), stream.next()) => {
                                    match next {
                                        Ok(x) => x,
                                        Err(_) => {
                                            return Err(io::Error::new(
                                                io::ErrorKind::TimedOut,
                                                "HTTP Range drain timeout (10s)",
                                            ));
                                        }
                                    }
                                }
                            };
                            match item {
                                Some(Ok(chunk)) => {
                                    if chunk.len() <= skip {
                                        skip -= chunk.len();
                                    } else {
                                        let rem = chunk[skip..].to_vec();
                                        return Ok((stream, rem));
                                    }
                                }
                                Some(Err(e)) => {
                                    return Err(io::Error::other(format!("HTTP read: {e}")));
                                }
                                None => {
                                    return Err(io::Error::new(
                                        io::ErrorKind::UnexpectedEof,
                                        "HTTP 200 ended before Range offset",
                                    ));
                                }
                            }
                        }
                        Ok((stream, Vec::new()))
                    })?;
                    self.pos = offset;
                    self.buf = drain_res.1;
                    self.buf_pos = 0;
                    *self.stream.lock().unwrap() = Some(drain_res.0);
                    return Ok(());
                }
            }

            self.pos = offset;
            *self.stream.lock().unwrap() = Some(Box::pin(resp.bytes_stream()));
            return Ok(());
        }
        Err(last_err)
    }

    fn pull_chunk(&mut self) -> io::Result<Option<bytes::Bytes>> {
        let cancel = self.cancel.clone();
        let mut g = self.stream.lock().unwrap();
        let Some(stream) = g.as_mut() else {
            return Ok(None);
        };
        self.rt.block_on(async {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => Err(io::Error::new(io::ErrorKind::Interrupted, "cancelled")),
                item = tokio::time::timeout(Duration::from_secs(10), stream.next()) => match item {
                    Ok(Some(Ok(b))) => Ok(Some(b)),
                    Ok(Some(Err(e))) => Err(io::Error::other(format!("HTTP read: {e}"))),
                    Ok(None) => Ok(None),
                    Err(_) => Err(io::Error::new(io::ErrorKind::TimedOut, "HTTP stream read timeout (10s)")),
                }
            }
        })
    }

    fn fill_buf(&mut self) -> io::Result<bool> {
        if self.buf_pos < self.buf.len() {
            return Ok(true);
        }
        if self.cancel.is_cancelled() {
            return Err(io::Error::new(io::ErrorKind::Interrupted, "cancelled"));
        }
        if self.stream.lock().unwrap().is_none() {
            self.connect_at(self.pos)?;
        }

        let mut retries = 0u8;
        loop {
            match self.pull_chunk() {
                Ok(Some(chunk)) => {
                    if chunk.is_empty() {
                        continue;
                    }
                    // Capture first HEADER_CACHE_MAX bytes when reading contiguously from 0
                    if self.pos == self.head_cache.len() as u64 && self.head_cache.len() < HEADER_CACHE_MAX {
                        let take = (HEADER_CACHE_MAX - self.head_cache.len()).min(chunk.len());
                        self.head_cache.extend_from_slice(&chunk[..take]);
                    }
                    self.buf.clear();
                    self.buf.extend_from_slice(&chunk);
                    self.buf_pos = 0;
                    return Ok(true);
                }
                Ok(None) => {
                    if self.seekable
                        && let Some(total) = self.total_len
                        && self.pos < total
                        && retries < 5
                        && !self.cancel.is_cancelled()
                    {
                        retries += 1;
                        eprintln!("tidal: HTTP premature EOF at byte {}/{} (retry {retries}/5)", self.pos, total);
                        let cur = self.pos;
                        self.connect_at(cur)?;
                        continue;
                    }
                    return Ok(false);
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => return Err(e),
                Err(e) => {
                    if self.seekable && retries < 5 && !self.cancel.is_cancelled() {
                        retries += 1;
                        eprintln!("tidal: HTTP stream retry {retries}/5 at byte {}: {e}", self.pos);
                        let cur = self.pos;
                        self.connect_at(cur)?;
                        continue;
                    }
                    return Err(e);
                }
            }
        }
    }
}

impl Read for HttpSeekableSource {
    fn read(&mut self, dst: &mut [u8]) -> io::Result<usize> {
        if dst.is_empty() {
            return Ok(0);
        }
        if self.cancel.is_cancelled() {
            return Err(io::Error::new(io::ErrorKind::Interrupted, "cancelled"));
        }
        // Serve directly from in-memory header cache when seeking back into file header (ftyp/moov/flac)
        if self.stream.lock().unwrap().is_none()
            && self.buf_pos >= self.buf.len()
            && (self.pos as usize) < self.head_cache.len()
        {
            let start = self.pos as usize;
            let avail = self.head_cache.len() - start;
            let n = avail.min(dst.len());
            dst[..n].copy_from_slice(&self.head_cache[start..start + n]);
            self.pos += n as u64;
            return Ok(n);
        }
        if !self.fill_buf()? {
            return Ok(0);
        }
        let avail = self.buf.len() - self.buf_pos;
        let n = avail.min(dst.len());
        dst[..n].copy_from_slice(&self.buf[self.buf_pos..self.buf_pos + n]);
        self.buf_pos += n;
        self.pos += n as u64;
        Ok(n)
    }
}

impl Seek for HttpSeekableSource {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        let target: i64 = match pos {
            SeekFrom::Start(n) => n as i64,
            SeekFrom::Current(delta) => self.pos as i64 + delta,
            SeekFrom::End(delta) => {
                let len = self
                    .total_len
                    .ok_or_else(|| io::Error::new(io::ErrorKind::Unsupported, "unknown length"))?;
                len as i64 + delta
            }
        };
        if target < 0 {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "negative seek"));
        }
        let new_pos = target as u64;
        if new_pos == self.pos {
            return Ok(self.pos);
        }
        // Backward or forward seek inside current buffer?
        if new_pos > self.pos {
            let delta = (new_pos - self.pos) as usize;
            let buf_rem = self.buf.len().saturating_sub(self.buf_pos);
            if delta <= buf_rem {
                self.buf_pos += delta;
                self.pos = new_pos;
                return Ok(self.pos);
            }
            if delta <= 32 * 1024 && self.stream.lock().unwrap().is_some() {
                let mut sink = [0u8; 4096];
                let mut left = delta;
                while left > 0 {
                    let take = left.min(sink.len());
                    let n = self.read(&mut sink[..take])?;
                    if n == 0 {
                        break;
                    }
                    left -= n;
                }
                return Ok(self.pos);
            }
        } else {
            let back = (self.pos - new_pos) as usize;
            if back <= self.buf_pos {
                self.buf_pos -= back;
                self.pos = new_pos;
                return Ok(self.pos);
            }
        }
        if !self.seekable && (new_pos as usize) >= self.head_cache.len() {
            return Err(io::Error::new(io::ErrorKind::Unsupported, "stream not seekable"));
        }
        // Lazy reconnect on next read() (or served from head_cache if < HEADER_CACHE_MAX)
        *self.stream.lock().unwrap() = None;
        self.buf.clear();
        self.buf_pos = 0;
        self.pos = new_pos;
        Ok(self.pos)
    }
}

impl MediaSource for HttpSeekableSource {
    fn is_seekable(&self) -> bool {
        self.seekable && self.report_seekable
    }

    fn byte_len(&self) -> Option<u64> {
        self.total_len
    }
}

fn mini1_helper() -> Option<PathBuf> {
    let p = PathBuf::from("/data/opt/jarvisd/mini1-pcm");
    p.is_file().then_some(p)
}

fn downmix_mono(stereo: &[u8], out: &mut Vec<u8>) {
    out.clear();
    out.reserve(stereo.len() / 2);
    for f in stereo.chunks_exact(4) {
        let l = i16::from_le_bytes([f[0], f[1]]) as i32;
        let r = i16::from_le_bytes([f[2], f[3]]) as i32;
        out.extend_from_slice(&(((l + r) / 2) as i16).to_le_bytes());
    }
}

#[cfg(unix)]
fn send_signal(pid: u32, sig: libc::c_int) {
    if pid > 1 {
        unsafe {
            libc::kill(pid as libc::pid_t, sig);
        }
    }
}

#[cfg(unix)]
fn pid_alive(pid: u32) -> bool {
    if pid <= 1 {
        return false;
    }
    unsafe { libc::kill(pid as libc::pid_t, 0) == 0 }
}

/// Async ALSA `aplay` / `mini1-pcm` handle with clean `SIGINT` shutdown so ALSA `dmix`
/// always executes `snd_pcm_dmix_close()` and never gets wedged in `state: PREPARED`.
struct AplayHandle {
    child: Option<Child>,
    stdin: Option<ChildStdin>,
    shared_pid: Arc<AtomicU32>,
    device: Option<String>,
    use_mono: bool,
    mono_buf: Vec<u8>,
    cancel: CancelToken,
}

impl AplayHandle {
    fn new(shared_pid: Arc<AtomicU32>, cancel: CancelToken) -> Self {
        Self {
            child: None,
            stdin: None,
            shared_pid,
            device: None,
            use_mono: false,
            mono_buf: Vec::new(),
            cancel,
        }
    }

    /// Cleanly terminates `aplay`:
    /// - `interrupt = false` (EOF): closes stdin and waits up to 1.5s for drain.
    /// - `interrupt = true` (stop/pause/next/error): closes stdin, sends `SIGINT` so `aplay`
    ///   cleanly runs `snd_pcm_close()` and releases ALSA `dmix`, waits up to 500ms,
    ///   escalating to `SIGTERM` -> `SIGKILL` only if truly unresponsive.
    async fn close_graceful(&mut self, interrupt: bool) {
        drop(self.stdin.take());
        let Some(mut child) = self.child.take() else {
            self.shared_pid.store(0, Ordering::SeqCst);
            return;
        };
        let pid = child.id().unwrap_or(0);

        if !interrupt {
            let drained = tokio::select! {
                biased;
                _ = self.cancel.cancelled() => false,
                res = tokio::time::timeout(Duration::from_millis(1500), child.wait()) => res.is_ok(),
            };
            if drained {
                self.shared_pid.store(0, Ordering::SeqCst);
                return;
            }
        }

        #[cfg(unix)]
        if pid > 1 {
            send_signal(pid, libc::SIGINT);
        }
        if tokio::time::timeout(Duration::from_millis(500), child.wait())
            .await
            .is_err()
        {
            #[cfg(unix)]
            if pid > 1 {
                send_signal(pid, libc::SIGTERM);
            }
            if tokio::time::timeout(Duration::from_millis(200), child.wait())
                .await
                .is_err()
            {
                let _ = child.kill().await;
                let _ = tokio::time::timeout(Duration::from_millis(200), child.wait()).await;
            }
        }
        self.shared_pid.store(0, Ordering::SeqCst);
    }

    async fn ensure_open(&mut self, bt_device: Option<&str>) -> io::Result<()> {
        if self.cancel.is_cancelled() {
            return Err(io::Error::new(io::ErrorKind::Interrupted, "cancelled"));
        }
        let want_dev = bt_device.map(str::to_string);
        let needs_reopen = self.child.is_none() || self.stdin.is_none() || self.device != want_dev;
        if !needs_reopen {
            return Ok(());
        }
        self.close_graceful(true).await;

        if self.cancel.is_cancelled() {
            return Err(io::Error::new(io::ErrorKind::Interrupted, "cancelled"));
        }

        let helper = mini1_helper();
        let (mut cmd, mono) = match (&want_dev, helper) {
            (Some(dev), _) => {
                let aplay = if Path::new("/usr/bin/aplay").exists() { "/usr/bin/aplay" } else { "aplay" };
                let mut c = Command::new(aplay);
                c.env("PATH", DEFAULT_PATH).args([
                    "-q", "-D", dev, "-t", "raw", "-f", "S16_LE", "-r", "48000", "-c", "2",
                ]);
                (c, false)
            }
            (None, Some(h)) => {
                let mut c = Command::new(h);
                c.env("PATH", DEFAULT_PATH)
                    .env("LD_LIBRARY_PATH", "/system/vendor/quasar/libs")
                    .arg("48000");
                (c, true)
            }
            (None, None) => {
                let aplay = if Path::new("/usr/bin/aplay").exists() { "/usr/bin/aplay" } else { "aplay" };
                let mut c = Command::new(aplay);
                c.env("PATH", DEFAULT_PATH).args([
                    "-q", "-D", "default", "-t", "raw", "-f", "S16_LE", "-r", "48000", "-c", "2",
                ]);
                (c, false)
            }
        };

        // Do NOT set kill_on_drop(true) — Tokio's kill_on_drop sends SIGKILL which can wedge ALSA dmix!
        let mut child = cmd
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|e| io::Error::other(format!("Не удалось запустить aplay: {e}")))?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| io::Error::other("Нет stdin у aplay"))?;
        let pid = child.id().unwrap_or(0);
        self.shared_pid.store(pid, Ordering::SeqCst);
        self.child = Some(child);
        self.stdin = Some(stdin);
        self.device = want_dev;
        self.use_mono = mono;

        // Close race window if cancelled concurrently during spawn
        if self.cancel.is_cancelled() {
            self.close_graceful(true).await;
            return Err(io::Error::new(io::ErrorKind::Interrupted, "cancelled"));
        }
        Ok(())
    }

    async fn write_pcm(&mut self, stereo_48k: &[u8], bt_device: Option<&str>) -> io::Result<()> {
        if stereo_48k.is_empty() {
            return Ok(());
        }
        for attempt in 0..2u8 {
            self.ensure_open(bt_device).await?;
            let bytes: &[u8] = if self.use_mono {
                downmix_mono(stereo_48k, &mut self.mono_buf);
                self.mono_buf.as_slice()
            } else {
                stereo_48k
            };
            let Some(stdin) = self.stdin.as_mut() else {
                return Err(io::Error::other("aplay stdin закрыт"));
            };
            let write_res = tokio::select! {
                biased;
                _ = self.cancel.cancelled() => {
                    return Err(io::Error::new(io::ErrorKind::Interrupted, "cancelled"));
                }
                res = tokio::time::timeout(Duration::from_secs(3), stdin.write_all(bytes)) => res,
            };
            match write_res {
                Ok(Ok(())) => return Ok(()),
                Ok(Err(e)) => {
                    if self.cancel.is_cancelled() {
                        return Err(io::Error::new(io::ErrorKind::Interrupted, "cancelled"));
                    }
                    if attempt == 0 {
                        eprintln!("tidal: ALSA write error ({e}), reopening aplay cleanly");
                        self.close_graceful(true).await;
                        let cancelled = tokio::select! {
                            biased;
                            _ = self.cancel.cancelled() => true,
                            _ = tokio::time::sleep(Duration::from_millis(60)) => false,
                        };
                        if cancelled {
                            return Err(io::Error::new(io::ErrorKind::Interrupted, "cancelled"));
                        }
                        continue;
                    }
                    return Err(e);
                }
                Err(_elapsed) => {
                    if self.cancel.is_cancelled() {
                        return Err(io::Error::new(io::ErrorKind::Interrupted, "cancelled"));
                    }
                    if attempt == 0 {
                        eprintln!("tidal: ALSA write timed out (3s), resetting aplay via SIGINT");
                        self.close_graceful(true).await;
                        let cancelled = tokio::select! {
                            biased;
                            _ = self.cancel.cancelled() => true,
                            _ = tokio::time::sleep(Duration::from_millis(80)) => false,
                        };
                        if cancelled {
                            return Err(io::Error::new(io::ErrorKind::Interrupted, "cancelled"));
                        }
                        continue;
                    }
                    return Err(io::Error::other("ALSA не принимает звук (таймаут)"));
                }
            }
        }
        Ok(())
    }
}

impl Drop for AplayHandle {
    fn drop(&mut self) {
        drop(self.stdin.take());
        if let Some(child) = self.child.take() {
            #[cfg(unix)]
            if let Some(pid) = child.id() {
                send_signal(pid, libc::SIGINT);
            }
        }
        self.shared_pid.store(0, Ordering::SeqCst);
    }
}

struct DecodeSink {
    rt: tokio::runtime::Handle,
    cancel: CancelToken,
    tx: mpsc::Sender<Vec<f32>>,
    resampler: Resampler,
    stereo_tmp: Vec<(f32, f32)>,
    resampled_tmp: Vec<(f32, f32)>,
    float_accum: Vec<f32>,
    chunks_sent: usize,
}

impl DecodeSink {
    fn new(rt: tokio::runtime::Handle, cancel: CancelToken, tx: mpsc::Sender<Vec<f32>>) -> Self {
        Self {
            rt,
            cancel,
            tx,
            resampler: Resampler::default(),
            stereo_tmp: Vec::with_capacity(4096),
            resampled_tmp: Vec::with_capacity(4096),
            float_accum: Vec::with_capacity(CHUNK_SAMPLES * 2),
            chunks_sent: 0,
        }
    }

    fn sent_any(&self) -> bool {
        self.chunks_sent > 0
    }

    fn send_chunk(&mut self, chunk: Vec<f32>) -> Result<(), String> {
        let cancel = self.cancel.clone();
        let tx = self.tx.clone();
        self.rt.block_on(async move {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => Err("cancelled".to_string()),
                r = tx.send(chunk) => r.map_err(|_| "cancelled".to_string()),
            }
        })?;
        self.chunks_sent += 1;
        Ok(())
    }

    fn push_samples(&mut self, src_rate: u32, channels: usize, interleaved: &[f32]) -> Result<(), String> {
        if self.cancel.is_cancelled() {
            return Err("cancelled".into());
        }
        self.stereo_tmp.clear();
        if channels == 1 {
            self.stereo_tmp.reserve(interleaved.len());
            for &s in interleaved {
                self.stereo_tmp.push((s, s));
            }
        } else if channels >= 2 {
            self.stereo_tmp.reserve(interleaved.len() / channels);
            for frame in interleaved.chunks_exact(channels) {
                self.stereo_tmp.push((frame[0], frame[1]));
            }
        } else {
            return Ok(());
        }

        self.resampler
            .push_stereo(src_rate, &self.stereo_tmp, &mut self.resampled_tmp);

        for i in 0..self.resampled_tmp.len() {
            let (l, r) = self.resampled_tmp[i];
            self.float_accum.push(l);
            self.float_accum.push(r);
            if self.float_accum.len() >= CHUNK_SAMPLES {
                let chunk: Vec<f32> = self.float_accum.drain(..CHUNK_SAMPLES).collect();
                self.send_chunk(chunk)?;
            }
        }
        Ok(())
    }

    fn flush_tail(&mut self) -> Result<(), String> {
        if self.cancel.is_cancelled() {
            return Err("cancelled".into());
        }
        let usable = self.float_accum.len() - (self.float_accum.len() % 2);
        if usable > 0 {
            let chunk: Vec<f32> = self.float_accum.drain(..usable).collect();
            self.send_chunk(chunk)?;
        }
        Ok(())
    }
}

fn decode_media_source(
    source: Box<dyn MediaSource>,
    mime_type: &str,
    codecs: &str,
    start_sec: f64,
    sink: &mut DecodeSink,
) -> Result<(), String> {
    let mss = MediaSourceStream::new(source, Default::default());
    let mut hint = Hint::new();
    let ml = mime_type.to_lowercase();
    let cl = codecs.to_lowercase();
    if ml.contains("flac") || (cl.contains("flac") && !ml.contains("mp4")) {
        hint.with_extension("flac").mime_type("audio/flac");
    } else if ml.contains("mp4") || cl.contains("mp4a") {
        hint.with_extension("m4a").mime_type("audio/mp4");
    } else if ml.contains("mpeg") || ml.contains("mp3") {
        hint.with_extension("mp3").mime_type("audio/mpeg");
    }

    let probed = symphonia::default::get_probe()
        .format(
            &hint,
            mss,
            &FormatOptions {
                enable_gapless: true,
                ..Default::default()
            },
            &MetadataOptions::default(),
        )
        .map_err(|e| {
            if sink.cancel.is_cancelled() {
                "cancelled".to_string()
            } else {
                format!("Декодер probe: {e}")
            }
        })?;

    let mut format = probed.format;
    let track = format
        .tracks()
        .iter()
        .find(|t| t.codec_params.codec != CODEC_TYPE_NULL)
        .ok_or("Не найдена аудиодорожка")?
        .clone();
    let track_id = track.id;

    if start_sec > 0.5
        && let Err(e) = format.seek(
            SeekMode::Coarse,
            SeekTo::Time {
                time: Time::from(start_sec),
                track_id: Some(track_id),
            },
        )
    {
        if sink.cancel.is_cancelled() {
            return Err("cancelled".into());
        }
        eprintln!("tidal: seek({start_sec:.1}s) warning: {e}");
    }

    let mut decoder = symphonia::default::get_codecs()
        .make(&track.codec_params, &DecoderOptions::default())
        .map_err(|e| format!("Инициализация кодека: {e}"))?;

    let mut sample_buf: Option<SampleBuffer<f32>> = None;

    loop {
        if sink.cancel.is_cancelled() {
            return Err("cancelled".into());
        }
        let packet = match format.next_packet() {
            Ok(p) => p,
            Err(SymError::IoError(e)) if e.kind() == io::ErrorKind::UnexpectedEof => break,
            Err(SymError::IoError(e)) if e.kind() == io::ErrorKind::Interrupted => {
                return Err("cancelled".into());
            }
            Err(SymError::ResetRequired) => {
                decoder.reset();
                continue;
            }
            Err(e) => {
                if sink.cancel.is_cancelled() {
                    return Err("cancelled".into());
                }
                return Err(format!("Чтение пакета: {e}"));
            }
        };
        if packet.track_id() != track_id {
            continue;
        }
        match decoder.decode(&packet) {
            Ok(audio_buf) => {
                let spec = *audio_buf.spec();
                let frames = audio_buf.frames();
                if frames == 0 {
                    continue;
                }
                let need_new = sample_buf
                    .as_ref()
                    .is_none_or(|b| b.capacity() < frames * spec.channels.count());
                if need_new {
                    sample_buf = Some(SampleBuffer::<f32>::new(audio_buf.capacity() as u64, spec));
                }
                if let Some(sb) = sample_buf.as_mut() {
                    sb.copy_interleaved_ref(audio_buf);
                    sink.push_samples(spec.rate, spec.channels.count(), sb.samples())?;
                }
            }
            Err(SymError::DecodeError(_)) => continue,
            Err(SymError::IoError(e)) if e.kind() == io::ErrorKind::UnexpectedEof => break,
            Err(e) => {
                if sink.cancel.is_cancelled() {
                    return Err("cancelled".into());
                }
                return Err(format!("Ошибка декодирования: {e}"));
            }
        }
    }

    Ok(())
}

async fn fetch_bytes_cancellable(
    client: &Client,
    url: &str,
    cancel: &CancelToken,
    label: &str,
) -> Result<Vec<u8>, String> {
    let mut last_err = format!("{label}: failed");
    for attempt in 0..3u8 {
        if cancel.is_cancelled() {
            return Err("cancelled".into());
        }
        if attempt > 0 {
            let backoff = Duration::from_millis(250 * (1 << (attempt - 1)));
            let stop = tokio::select! {
                biased;
                _ = cancel.cancelled() => true,
                _ = tokio::time::sleep(backoff) => false,
            };
            if stop {
                return Err("cancelled".into());
            }
        }
        let res = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err("cancelled".into()),
            r = async {
                let resp = client.get(url).send().await.map_err(|e| format!("{label}: {e}"))?;
                if !resp.status().is_success() {
                    return Err(format!("{label} HTTP {}", resp.status()));
                }
                resp.bytes().await.map(|b| b.to_vec()).map_err(|e| format!("{label} body: {e}"))
            } => r,
        };
        match res {
            Ok(b) => return Ok(b),
            Err(e) => last_err = e,
        }
    }
    Err(last_err)
}

pub enum PlaybackDone {
    Ended,
    Cancelled,
    Error(String),
}

struct ActiveJob {
    cancel: CancelToken,
    aplay_pid: Arc<AtomicU32>,
    handle: tokio::task::JoinHandle<()>,
}

pub struct AudioPlayer {
    gain: Arc<AtomicU32>,
    pos_ms: Arc<AtomicU64>,
    generation: AtomicU64,
    in_dialog: Arc<AtomicBool>,
    dialog_notify: Arc<Notify>,
    active: tokio::sync::Mutex<Option<ActiveJob>>,
    /// Lock-free mirror for synchronous `Plugin::stop()` shutdown hook.
    sync_cancel: Mutex<Option<(CancelToken, Arc<AtomicU32>)>>,
    last_api_start: Arc<Mutex<Option<Instant>>>,
}

impl AudioPlayer {
    pub fn new() -> Self {
        Self {
            gain: Arc::new(AtomicU32::new(0.475f32.to_bits())),
            pos_ms: Arc::new(AtomicU64::new(0)),
            generation: AtomicU64::new(0),
            in_dialog: Arc::new(AtomicBool::new(false)),
            dialog_notify: Arc::new(Notify::new()),
            active: tokio::sync::Mutex::new(None),
            sync_cancel: Mutex::new(None),
            last_api_start: Arc::new(Mutex::new(None)),
        }
    }

    pub fn current_generation(&self) -> u64 {
        self.generation.load(Ordering::SeqCst)
    }

    /// Tracks YaJarvis dialog lifecycle (`events` permission) so music waits for assistant speech to finish.
    pub fn on_dialog_event(&self, event_type: &str) {
        match event_type {
            "dialog.listening" | "dialog.thinking" | "dialog.speaking_start" => {
                self.in_dialog.store(true, Ordering::Release);
            }
            "dialog.ended" => {
                self.in_dialog.store(false, Ordering::Release);
                self.dialog_notify.notify_waiters();
            }
            _ => {}
        }
    }

    pub fn set_gain(&self, v: f32) {
        let clamped = if v.is_finite() { v.clamp(0.0, 1.0) } else { 0.475 };
        self.gain.store(clamped.to_bits(), Ordering::Relaxed);
    }

    pub fn pos_sec(&self) -> f64 {
        self.pos_ms.load(Ordering::Relaxed) as f64 / 1000.0
    }

    pub fn bump_generation(&self) -> u64 {
        self.generation.fetch_add(1, Ordering::SeqCst) + 1
    }

    /// Stops playback cleanly using `SIGINT` and awaits full ALSA `dmix` release (~10-30 ms).
    pub async fn stop_and_wait(&self) -> u64 {
        let new_gen = self.generation.fetch_add(1, Ordering::SeqCst) + 1;
        let job = self.active.lock().await.take();
        *self.sync_cancel.lock().unwrap() = None;

        if let Some(mut job) = job {
            job.cancel.cancel();
            #[cfg(unix)]
            {
                let pid = job.aplay_pid.load(Ordering::SeqCst);
                if pid > 1 {
                    send_signal(pid, libc::SIGINT);
                }
            }
            // Wait for consumer to finish closing aplay cleanly & flushing music.pcm
            if tokio::time::timeout(Duration::from_millis(800), &mut job.handle)
                .await
                .is_err()
            {
                #[cfg(unix)]
                {
                    let pid = job.aplay_pid.load(Ordering::SeqCst);
                    if pid > 1 {
                        send_signal(pid, libc::SIGTERM);
                    }
                }
                if tokio::time::timeout(Duration::from_millis(250), &mut job.handle)
                    .await
                    .is_err()
                {
                    #[cfg(unix)]
                    {
                        let pid = job.aplay_pid.swap(0, Ordering::SeqCst);
                        if pid > 1 {
                            send_signal(pid, libc::SIGKILL);
                        }
                    }
                    job.handle.abort();
                }
            }
        }
        new_gen
    }

    /// Synchronous stop for `Plugin::stop()` on process shutdown — still uses `SIGINT` first.
    pub fn stop_sync(&self) -> u64 {
        let new_gen = self.generation.fetch_add(1, Ordering::SeqCst) + 1;
        if let Some((cancel, pid_arc)) = self.sync_cancel.lock().unwrap().take() {
            cancel.cancel();
            #[cfg(unix)]
            {
                let pid = pid_arc.load(Ordering::SeqCst);
                if pid > 1 {
                    send_signal(pid, libc::SIGINT);
                    for _ in 0..30 {
                        if !pid_alive(pid) {
                            break;
                        }
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    if pid_alive(pid) {
                        send_signal(pid, libc::SIGTERM);
                        std::thread::sleep(Duration::from_millis(50));
                    }
                }
            }
        }
        new_gen
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn start_with_gen(
        &self,
        my_gen: u64,
        tidal: Arc<TidalClient>,
        host: HostLink,
        track: Track,
        quality: String,
        start_sec: f64,
        on_progress: Arc<dyn Fn(u64, f64) + Send + Sync>,
        on_done: Arc<dyn Fn(u64, PlaybackDone) + Send + Sync>,
    ) -> bool {
        let mut active_guard = self.active.lock().await;
        // Abort if a newer stop/start already bumped generation while we waited
        if self.generation.load(Ordering::SeqCst) != my_gen {
            return false;
        }
        self.pos_ms.store((start_sec.max(0.0) * 1000.0) as u64, Ordering::Relaxed);

        let needs_debounce = !tidal.has_cached_stream_plan(&track.id, &quality)
            && self
                .last_api_start
                .lock()
                .unwrap()
                .is_some_and(|t| t.elapsed() < Duration::from_millis(1200));
        let last_api_start_bg = self.last_api_start.clone();

        let cancel = CancelToken::new();
        let aplay_pid = Arc::new(AtomicU32::new(0));
        let gain = self.gain.clone();
        let pos_ms = self.pos_ms.clone();
        let in_dialog = self.in_dialog.clone();
        let dialog_notify = self.dialog_notify.clone();
        let cancel_bg = cancel.clone();
        let pid_bg = aplay_pid.clone();

        *self.sync_cancel.lock().unwrap() = Some((cancel.clone(), aplay_pid.clone()));

        let handle = tokio::spawn(async move {
            let started_at = Instant::now();
            if needs_debounce {
                let cancelled = tokio::select! {
                    biased;
                    _ = cancel_bg.cancelled() => true,
                    _ = tokio::time::sleep(Duration::from_millis(350)) => false,
                };
                if cancelled {
                    on_done(my_gen, PlaybackDone::Cancelled);
                    return;
                }
            }
            if !tidal.has_cached_stream_plan(&track.id, &quality) {
                *last_api_start_bg.lock().unwrap() = Some(Instant::now());
            }
            // 1. Fetch stream manifest (cancellable)
            let plan = tokio::select! {
                biased;
                _ = cancel_bg.cancelled() => {
                    on_done(my_gen, PlaybackDone::Cancelled);
                    return;
                }
                res = tidal.get_stream_plan(&track.id, &quality) => match res {
                    Ok(p) => p,
                    Err(e) => {
                        if cancel_bg.is_cancelled() {
                            on_done(my_gen, PlaybackDone::Cancelled);
                        } else {
                            on_done(my_gen, PlaybackDone::Error(e));
                        }
                        return;
                    }
                }
            };
            if cancel_bg.is_cancelled() {
                on_done(my_gen, PlaybackDone::Cancelled);
                return;
            }

            let (tx, mut rx) = mpsc::channel::<Vec<f32>>(PCM_CHANNEL_CAP);
            let rt = tokio::runtime::Handle::current();
            let stream_client = tidal.stream_client();
            let cancel_prod = cancel_bg.clone();
            let effective_start_ms = Arc::new(AtomicU64::new((start_sec.max(0.0) * 1000.0) as u64));
            let start_ms_prod = effective_start_ms.clone();

            // 2. Spawn producer task (HTTP streaming + symphonia decode + resample -> 1.6s jitter buffer)
            let tidal_prod = tidal.clone();
            let track_id_prod = track.id.clone();
            let quality_prod = quality.clone();
            let producer = tokio::task::spawn_blocking(move || -> Result<(), String> {
                let mut sink = DecodeSink::new(rt.clone(), cancel_prod.clone(), tx);
                let res = match plan {
                    StreamPlan::DirectUrl {
                        url,
                        mime_type,
                        codecs,
                    } => {
                        let initial_seekable = start_sec > 0.5;
                        match HttpSeekableSource::open(
                            rt.clone(),
                            stream_client.clone(),
                            tidal_prod.clone(),
                            track_id_prod.clone(),
                            quality_prod.clone(),
                            url.clone(),
                            cancel_prod.clone(),
                            initial_seekable,
                        ) {
                            Ok(src) => {
                                let res = decode_media_source(
                                    Box::new(src),
                                    &mime_type,
                                    &codecs,
                                    start_sec,
                                    &mut sink,
                                );
                                match res {
                                    Err(ref e)
                                        if !initial_seekable
                                            && !sink.sent_any()
                                            && !cancel_prod.is_cancelled()
                                            && e.to_lowercase().contains("missing moov") =>
                                    {
                                        eprintln!("tidal: non-faststart MP4, retrying seekable probe");
                                        match HttpSeekableSource::open(
                                            rt.clone(),
                                            stream_client,
                                            tidal_prod,
                                            track_id_prod,
                                            quality_prod,
                                            url,
                                            cancel_prod.clone(),
                                            true,
                                        ) {
                                            Ok(src2) => decode_media_source(
                                                Box::new(src2),
                                                &mime_type,
                                                &codecs,
                                                start_sec,
                                                &mut sink,
                                            ),
                                            Err(e2) => {
                                                if cancel_prod.is_cancelled() {
                                                    Err("cancelled".into())
                                                } else {
                                                    Err(format!("Открытие потока: {e2}"))
                                                }
                                            }
                                        }
                                    }
                                    other => other,
                                }
                            }
                            Err(e) => {
                                if cancel_prod.is_cancelled() {
                                    Err("cancelled".into())
                                } else {
                                    Err(format!("Открытие потока: {e}"))
                                }
                            }
                        }
                    }
                    StreamPlan::DashSegments {
                        init_url,
                        segments,
                        mime_type,
                        codecs,
                    } => {
                        let init_res = rt.block_on(fetch_bytes_cancellable(
                            &stream_client,
                            &init_url,
                            &cancel_prod,
                            "DASH init",
                        ));
                        match init_res {
                            Err(e) => Err(e),
                            Ok(init_bytes) => {
                                let mut acc_sec = 0.0;
                                let mut seg_idx = 0usize;
                                while seg_idx < segments.len() && acc_sec + segments[seg_idx].1 < start_sec {
                                    acc_sec += segments[seg_idx].1;
                                    seg_idx += 1;
                                }
                                start_ms_prod.store((acc_sec * 1000.0) as u64, Ordering::Relaxed);
                                let mut err_out = Ok(());
                                for (seg_url, _) in segments.iter().skip(seg_idx) {
                                    if cancel_prod.is_cancelled() {
                                        err_out = Err("cancelled".into());
                                        break;
                                    }
                                    match rt.block_on(fetch_bytes_cancellable(
                                        &stream_client,
                                        seg_url,
                                        &cancel_prod,
                                        "DASH seg",
                                    )) {
                                        Ok(sb) => {
                                            let mut combined = Vec::with_capacity(init_bytes.len() + sb.len());
                                            combined.extend_from_slice(&init_bytes);
                                            combined.extend_from_slice(&sb);
                                            if let Err(e) = decode_media_source(
                                                Box::new(Cursor::new(combined)),
                                                &mime_type,
                                                &codecs,
                                                0.0,
                                                &mut sink,
                                            ) {
                                                err_out = Err(e);
                                                break;
                                            }
                                        }
                                        Err(e) => {
                                            err_out = Err(e);
                                            break;
                                        }
                                    }
                                }
                                err_out
                            }
                        }
                    }
                };
                if res.is_ok() {
                    let _ = sink.flush_tail();
                }
                res
            });

            // 3. Consumer: prebuffer 240ms, apply live gain/fade, route music.pcm, write to async aplay
            let mut aplay = AplayHandle::new(pid_bg, cancel_bg.clone());
            let mut prebuf: Vec<Vec<f32>> = Vec::with_capacity(PREBUFFER_CHUNKS);
            let mut producer_eof = false;

            let mut prebuf_err: Option<String> = None;
            while prebuf.len() < PREBUFFER_CHUNKS {
                let next = tokio::select! {
                    biased;
                    _ = cancel_bg.cancelled() => {
                        drop(rx);
                        let _ = tokio::time::timeout(Duration::from_millis(150), producer).await;
                        on_done(my_gen, PlaybackDone::Cancelled);
                        return;
                    }
                    c = tokio::time::timeout(Duration::from_secs(15), rx.recv()) => match c {
                        Ok(item) => item,
                        Err(_) => {
                            eprintln!("tidal: prebuffer timeout (15s) for track {}", track.id);
                            prebuf_err = Some("Таймаут загрузки трека Tidal (15 с)".into());
                            break;
                        }
                    },
                };
                match next {
                    Some(chunk) => prebuf.push(chunk),
                    None => {
                        producer_eof = true;
                        break;
                    }
                }
            }
            if let Some(err) = prebuf_err {
                cancel_bg.cancel();
                drop(rx);
                let _ = tokio::time::timeout(Duration::from_millis(200), producer).await;
                on_done(my_gen, PlaybackDone::Error(err));
                return;
            }
            eprintln!(
                "tidal: prebuffered {} chunks in {} ms",
                prebuf.len(),
                started_at.elapsed().as_millis()
            );

            // 3b. If triggered during a voice dialog, hold audio output (track is already prebuffered in RAM)
            // until the assistant finishes speaking (`dialog.ended`), up to a 10s safety cap for slower Classic LLM+TTS / keep_talking.
            if !cancel_bg.is_cancelled() {
                let mut dialog_now = in_dialog.load(Ordering::Acquire);
                if !dialog_now {
                    if let Ok(Value::Bool(true)) = host
                        .call("dialog.active", Value::Null, Duration::from_millis(200))
                        .await
                    {
                        in_dialog.store(true, Ordering::Release);
                        dialog_now = true;
                    }
                }
                if dialog_now {
                    eprintln!("tidal: waiting for assistant speech to finish before opening ALSA");
                    let deadline = Instant::now() + Duration::from_secs(10);
                    loop {
                        if cancel_bg.is_cancelled() || Instant::now() >= deadline {
                            break;
                        }
                        if !in_dialog.load(Ordering::Acquire) {
                            break;
                        }
                        let step = deadline
                            .saturating_duration_since(Instant::now())
                            .min(Duration::from_millis(250));
                        let fut = dialog_notify.notified();
                        tokio::pin!(fut);
                        fut.as_mut().enable();
                        if !in_dialog.load(Ordering::Acquire) {
                            break;
                        }
                        tokio::select! {
                            biased;
                            _ = cancel_bg.cancelled() => break,
                            _ = fut => {
                                let _ = tokio::select! {
                                    biased;
                                    _ = cancel_bg.cancelled() => {},
                                    _ = tokio::time::sleep(Duration::from_millis(150)) => {},
                                };
                                break;
                            }
                            _ = tokio::time::sleep(step) => {
                                if let Ok(Value::Bool(false)) = host
                                    .call("dialog.active", Value::Null, Duration::from_millis(150))
                                    .await
                                {
                                    in_dialog.store(false, Ordering::Release);
                                    break;
                                }
                            }
                        }
                    }
                }
            }

            let mut prebuf_iter = prebuf.into_iter();
            let mut pcm_bytes: Vec<u8> = Vec::with_capacity(CHUNK_SAMPLES * 2);
            let mut cur_gain = f32::from_bits(gain.load(Ordering::Relaxed)).clamp(0.0, 1.0);
            let mut first_chunk = true;
            let mut sent_any_pcm = false;
            let mut frames_emitted: u64 = 0;
            let mut next_write = Instant::now();
            let mut last_state_push = Instant::now();
            let mut pushed_initial = false;
            let mut consumer_err: Option<String> = None;

            loop {
                if cancel_bg.is_cancelled() {
                    break;
                }
                let maybe_chunk = if let Some(c) = prebuf_iter.next() {
                    Some(c)
                } else if producer_eof {
                    None
                } else {
                    tokio::select! {
                        biased;
                        _ = cancel_bg.cancelled() => break,
                        c = tokio::time::timeout(Duration::from_secs(18), rx.recv()) => match c {
                            Ok(item) => item,
                            Err(_) => {
                                eprintln!("tidal: consumer stall watchdog triggered (18s without PCM)");
                                consumer_err = Some("Поток Tidal завис (таймаут буфера)".into());
                                break;
                            }
                        },
                    }
                };
                let Some(floats) = maybe_chunk else {
                    break;
                };

                // Smooth gain update (instant ducking down, gentle ramp up)
                let target_gain = f32::from_bits(gain.load(Ordering::Relaxed)).clamp(0.0, 1.0);
                cur_gain = if target_gain < cur_gain {
                    target_gain
                } else {
                    cur_gain + (target_gain - cur_gain) * 0.18
                };

                pcm_bytes.clear();
                for pair in floats.chunks_exact(2) {
                    let fade = if frames_emitted < FADE_IN_FRAMES {
                        let t = frames_emitted as f64 / FADE_IN_FRAMES as f64;
                        (std::f64::consts::FRAC_PI_2 * t).sin() as f32
                    } else {
                        1.0
                    };
                    let g = cur_gain * fade;
                    let li = (pair[0] * g * 32767.0).round().clamp(-32767.0, 32767.0) as i16;
                    let ri = (pair[1] * g * 32767.0).round().clamp(-32767.0, 32767.0) as i16;
                    pcm_bytes.extend_from_slice(&li.to_le_bytes());
                    pcm_bytes.extend_from_slice(&ri.to_le_bytes());
                    frames_emitted += 1;
                }
                if pcm_bytes.len() < 4 {
                    continue;
                }

                let is_first = first_chunk;
                first_chunk = false;
                sent_any_pcm = true;
                let b64 = B64.encode(&pcm_bytes);

                let reply = tokio::select! {
                    biased;
                    _ = cancel_bg.cancelled() => break,
                    r = host.call(
                        "music.pcm",
                        json!({"first": is_first, "pcm": b64}),
                        Duration::from_secs(2),
                    ) => r.unwrap_or(Value::Null),
                };

                if cancel_bg.is_cancelled() {
                    break;
                }

                let bt_dev = reply.get("device").and_then(Value::as_str);
                let core_paced = reply.get("paced").and_then(Value::as_bool) == Some(true);
                let out_slice: Vec<u8> = if reply.get("active").and_then(Value::as_bool) == Some(true) {
                    match reply.get("pcm").and_then(Value::as_str) {
                        Some(p_b64) if !p_b64.is_empty() => match B64.decode(p_b64) {
                            Ok(d) => d,
                            Err(_) => Vec::new(),
                        },
                        _ => Vec::new(),
                    }
                } else {
                    pcm_bytes.clone()
                };

                if !out_slice.is_empty() {
                    if !is_first && !core_paced
                        && let Some(deadline) = next_write.checked_sub(LEAD)
                        && deadline > Instant::now()
                    {
                        let stop = tokio::select! {
                            biased;
                            _ = cancel_bg.cancelled() => true,
                            _ = tokio::time::sleep_until(deadline.into()) => false,
                        };
                        if stop {
                            break;
                        }
                    }

                    if let Err(e) = aplay.write_pcm(&out_slice, bt_dev).await {
                        if e.kind() != io::ErrorKind::Interrupted && !cancel_bg.is_cancelled() {
                            consumer_err = Some(format!("ALSA: {e}"));
                        }
                        break;
                    }
                    let chunk_dur = Duration::from_secs_f64(out_slice.len() as f64 / BYTES_PER_SEC);
                    next_write = next_write.max(Instant::now()) + chunk_dur;
                }

                let base_start = effective_start_ms.load(Ordering::Relaxed) as f64 / 1000.0;
                let pos_sec = base_start + (frames_emitted as f64 / TARGET_RATE as f64);
                pos_ms.store((pos_sec * 1000.0) as u64, Ordering::Relaxed);
                if !pushed_initial || last_state_push.elapsed() >= Duration::from_secs(1) {
                    pushed_initial = true;
                    last_state_push = Instant::now();
                    on_progress(my_gen, pos_sec);
                }
            }

            // 4. Clean shutdown of aplay + music.pcm + producer
            drop(rx);
            let was_cancelled = cancel_bg.is_cancelled();

            if !was_cancelled && consumer_err.is_none() && sent_any_pcm {
                // Drain core music.pcm pipeline on natural EOF
                for _ in 0..20 {
                    if cancel_bg.is_cancelled() {
                        break;
                    }
                    let reply = tokio::select! {
                        biased;
                        _ = cancel_bg.cancelled() => break,
                        r = host.call(
                            "music.pcm",
                            json!({"first": false, "pcm": ""}),
                            Duration::from_millis(1200),
                        ) => r.unwrap_or(Value::Null),
                    };
                    let bt_dev = reply.get("device").and_then(Value::as_str);
                    if let Some(p_b64) = reply.get("pcm").and_then(Value::as_str)
                        && !p_b64.is_empty()
                        && let Ok(decoded) = B64.decode(p_b64)
                    {
                        let _ = aplay.write_pcm(&decoded, bt_dev).await;
                    }
                    if reply.get("active").and_then(Value::as_bool) != Some(true) {
                        break;
                    }
                }
                aplay.close_graceful(false).await;
            } else {
                // Release ALSA dmix FIRST (clean SIGINT + wait ~10-30ms) before notifying core!
                aplay.close_graceful(true).await;
                if sent_any_pcm {
                    let _ = host
                        .call(
                            "music.pcm",
                            json!({"first": false, "pcm": ""}),
                            Duration::from_millis(250),
                        )
                        .await;
                }
            }

            // Reap producer thread cleanly (bounded wait on cancel so slow DNS never delays ALSA release)
            if cancel_bg.is_cancelled() {
                let _ = tokio::time::timeout(Duration::from_millis(200), producer).await;
                on_done(my_gen, PlaybackDone::Cancelled);
                return;
            }
            let prod_res = producer.await;

            if cancel_bg.is_cancelled() {
                on_done(my_gen, PlaybackDone::Cancelled);
                return;
            }
            if let Some(err) = consumer_err {
                on_done(my_gen, PlaybackDone::Error(err));
                return;
            }
            match prod_res {
                Ok(Ok(())) => on_done(my_gen, PlaybackDone::Ended),
                Ok(Err(e)) if e == "cancelled" => on_done(my_gen, PlaybackDone::Cancelled),
                Ok(Err(e)) => on_done(my_gen, PlaybackDone::Error(e)),
                Err(e) => on_done(my_gen, PlaybackDone::Error(format!("Поток декодирования: {e}"))),
            }
        });

        *active_guard = Some(ActiveJob {
            cancel,
            aplay_pid,
            handle,
        });
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn http_source_gates_reported_seekable_while_keeping_range_retry_flag() {
        let rt = tokio::runtime::Handle::current();
        let tidal = Arc::new(
            TidalClient::new(
                std::env::temp_dir().join("yajarvis-tidal-nonexistent-session.json"),
                String::new(),
            )
            .unwrap(),
        );
        let client = tidal.stream_client();
        let mk = |seekable: bool, report_seekable: bool| HttpSeekableSource {
            rt: rt.clone(),
            client: client.clone(),
            tidal: tidal.clone(),
            track_id: "1".into(),
            quality: "LOSSLESS".into(),
            url: "http://127.0.0.1/test.mp4".into(),
            url_refreshed: false,
            cancel: CancelToken::new(),
            pos: 0,
            total_len: Some(1024),
            seekable,
            report_seekable,
            stream: Mutex::new(None),
            buf: Vec::new(),
            buf_pos: 0,
            head_cache: Vec::new(),
        };

        let fast = mk(true, false);
        assert!(fast.seekable, "Range retry flag must stay enabled");
        assert!(!fast.is_seekable(), "fast start must hide seekable from isomp4 probe");

        let seeking = mk(true, true);
        assert!(seeking.is_seekable());

        let non_range = mk(false, true);
        assert!(!non_range.is_seekable());
    }
}
