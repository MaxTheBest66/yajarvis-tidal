use crate::tidal::{StreamPlan, TidalClient, Track};
use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
use futures_util::StreamExt;
use jarvis_plugin_sdk::{Value, json, process::HostLink};
use reqwest::Client;
use std::{
    io::{self, Cursor, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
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

const TARGET_RATE: u32 = 48_000;
const CHUNK_FRAMES: usize = 4800; // 100 ms @ 48 kHz = 19,200 bytes = 25,600 base64 chars (< 30,720 limit)
const CHUNK_BYTES: usize = CHUNK_FRAMES * 4;
const FADE_IN_FRAMES: u64 = 4800; // 100 ms gentle fade-in
const DEFAULT_PATH: &str = "/opt/sbin:/opt/bin:/usr/sbin:/usr/bin:/sbin:/bin";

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

/// Low-RAM seekable HTTP MediaSource for symphonia (uses HTTP Range requests, ~64 KB buffer).
struct HttpSeekableSource {
    rt: tokio::runtime::Handle,
    client: Client,
    url: String,
    cancel: Arc<AtomicBool>,
    pos: u64,
    total_len: Option<u64>,
    seekable: bool,
    stream: Mutex<Option<ByteStream>>,
    buf: Vec<u8>,
    buf_pos: usize,
}

impl HttpSeekableSource {
    fn open(rt: tokio::runtime::Handle, client: Client, url: String, cancel: Arc<AtomicBool>) -> io::Result<Self> {
        let mut src = Self {
            rt,
            client,
            url,
            cancel,
            pos: 0,
            total_len: None,
            seekable: false,
            stream: Mutex::new(None),
            buf: Vec::new(),
            buf_pos: 0,
        };
        src.connect_at(0)?;
        Ok(src)
    }

    fn connect_at(&mut self, offset: u64) -> io::Result<()> {
        if self.cancel.load(Ordering::Relaxed) {
            return Err(io::Error::new(io::ErrorKind::Interrupted, "cancelled"));
        }
        *self.stream.lock().unwrap() = None;
        self.buf.clear();
        self.buf_pos = 0;

        let client = self.client.clone();
        let url = self.url.clone();
        let resp = self
            .rt
            .block_on(async move {
                let mut req = client.get(&url);
                if offset > 0 {
                    req = req.header("Range", format!("bytes={offset}-"));
                } else {
                    req = req.header("Range", "bytes=0-");
                }
                req.send().await
            })
            .map_err(|e| io::Error::other(format!("HTTP stream: {e}")))?;

        let status = resp.status().as_u16();
        if status != 200 && status != 206 {
            return Err(io::Error::other(format!("HTTP stream status {status}")));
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
        }

        self.pos = offset;
        *self.stream.lock().unwrap() = Some(Box::pin(resp.bytes_stream()));
        Ok(())
    }

    fn fill_buf(&mut self) -> io::Result<bool> {
        if self.buf_pos < self.buf.len() {
            return Ok(true);
        }
        if self.cancel.load(Ordering::Relaxed) {
            return Err(io::Error::new(io::ErrorKind::Interrupted, "cancelled"));
        }
        if self.stream.lock().unwrap().is_none() {
            self.connect_at(self.pos)?;
        }
        let next = {
            let mut g = self.stream.lock().unwrap();
            let Some(stream) = g.as_mut() else {
                return Ok(false);
            };
            self.rt.block_on(async { stream.next().await })
        };
        match next {
            Some(Ok(chunk)) => {
                if chunk.is_empty() {
                    return self.fill_buf();
                }
                self.buf.clear();
                self.buf.extend_from_slice(&chunk);
                self.buf_pos = 0;
                Ok(true)
            }
            Some(Err(e)) => {
                if self.seekable && !self.cancel.load(Ordering::Relaxed) {
                    let cur = self.pos;
                    self.connect_at(cur)?;
                    let retry = {
                        let mut g = self.stream.lock().unwrap();
                        let Some(stream2) = g.as_mut() else {
                            return Ok(false);
                        };
                        self.rt.block_on(async { stream2.next().await })
                    };
                    if let Some(Ok(chunk)) = retry {
                        self.buf.clear();
                        self.buf.extend_from_slice(&chunk);
                        self.buf_pos = 0;
                        return Ok(!self.buf.is_empty());
                    }
                }
                Err(io::Error::other(format!("HTTP read: {e}")))
            }
            None => Ok(false),
        }
    }
}

impl Read for HttpSeekableSource {
    fn read(&mut self, dst: &mut [u8]) -> io::Result<usize> {
        if dst.is_empty() {
            return Ok(0);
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
        // Small forward skip within current buffer or <= 32 KB: avoid HTTP reconnect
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
        }
        if !self.seekable {
            return Err(io::Error::new(io::ErrorKind::Unsupported, "stream not seekable"));
        }
        // Lazy reconnect on next read()
        *self.stream.lock().unwrap() = None;
        self.buf.clear();
        self.buf_pos = 0;
        self.pos = new_pos;
        Ok(self.pos)
    }
}

impl MediaSource for HttpSeekableSource {
    fn is_seekable(&self) -> bool {
        self.seekable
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

struct AplayHandle {
    child: Option<Child>,
    shared_pid: Arc<AtomicU32>,
    device: Option<String>,
    use_mono: bool,
    mono_buf: Vec<u8>,
}

impl AplayHandle {
    fn new(shared_pid: Arc<AtomicU32>) -> Self {
        Self {
            child: None,
            shared_pid,
            device: None,
            use_mono: false,
            mono_buf: Vec::new(),
        }
    }

    fn close(&mut self) {
        self.shared_pid.store(0, Ordering::SeqCst);
        if let Some(mut c) = self.child.take() {
            let _ = c.stdin.take();
            let _ = c.kill();
            let _ = c.wait();
        }
    }

    fn ensure_open(&mut self, bt_device: Option<&str>) -> io::Result<()> {
        let want_dev = bt_device.map(str::to_string);
        let needs_reopen = self.child.is_none() || self.device != want_dev;
        if !needs_reopen {
            return Ok(());
        }
        self.close();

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

        let child = cmd
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|e| io::Error::other(format!("Не удалось запустить aplay: {e}")))?;
        self.shared_pid.store(child.id(), Ordering::SeqCst);
        self.child = Some(child);
        self.device = want_dev;
        self.use_mono = mono;
        Ok(())
    }

    fn write_pcm(&mut self, stereo_48k: &[u8], bt_device: Option<&str>) -> io::Result<()> {
        if stereo_48k.is_empty() {
            return Ok(());
        }
        self.ensure_open(bt_device)?;
        let bytes = if self.use_mono {
            downmix_mono(stereo_48k, &mut self.mono_buf);
            self.mono_buf.as_slice()
        } else {
            stereo_48k
        };
        if let Some(child) = self.child.as_mut()
            && let Some(stdin) = child.stdin.as_mut()
        {
            stdin.write_all(bytes)?;
        }
        Ok(())
    }
}

impl Drop for AplayHandle {
    fn drop(&mut self) {
        self.close();
    }
}

struct PcmPipeline {
    rt: tokio::runtime::Handle,
    host: HostLink,
    cancel: Arc<AtomicBool>,
    gain: Arc<AtomicU32>,
    pos_ms: Arc<AtomicU64>,
    aplay: AplayHandle,
    resampler: Resampler,
    pcm_accum: Vec<u8>,
    stereo_tmp: Vec<(f32, f32)>,
    resampled_tmp: Vec<(f32, f32)>,
    first_chunk: bool,
    frames_emitted: u64,
    start_sec: f64,
    last_state_push: Instant,
    on_progress: Arc<dyn Fn(f64) + Send + Sync>,
}

impl PcmPipeline {
    fn push_samples(&mut self, src_rate: u32, channels: usize, interleaved: &[f32]) -> Result<(), String> {
        if self.cancel.load(Ordering::Relaxed) {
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

        let cur_gain = f32::from_bits(self.gain.load(Ordering::Relaxed)).clamp(0.0, 1.0);
        for i in 0..self.resampled_tmp.len() {
            let (l, r) = self.resampled_tmp[i];
            let fade = if self.frames_emitted < FADE_IN_FRAMES {
                let t = self.frames_emitted as f64 / FADE_IN_FRAMES as f64;
                (std::f64::consts::FRAC_PI_2 * t).sin() as f32
            } else {
                1.0
            };
            let g = cur_gain * fade;
            let li = (l * g * 32767.0).round().clamp(-32767.0, 32767.0) as i16;
            let ri = (r * g * 32767.0).round().clamp(-32767.0, 32767.0) as i16;
            self.pcm_accum.extend_from_slice(&li.to_le_bytes());
            self.pcm_accum.extend_from_slice(&ri.to_le_bytes());
            self.frames_emitted += 1;

            if self.pcm_accum.len() >= CHUNK_BYTES {
                self.flush_chunk()?;
            }
        }
        Ok(())
    }

    fn flush_chunk(&mut self) -> Result<(), String> {
        if self.pcm_accum.len() < 4 {
            return Ok(());
        }
        if self.cancel.load(Ordering::Relaxed) {
            return Err("cancelled".into());
        }
        let usable = self.pcm_accum.len() - (self.pcm_accum.len() % 4);
        let chunk: Vec<u8> = self.pcm_accum.drain(..usable).collect();
        let b64 = B64.encode(&chunk);
        let is_first = self.first_chunk;
        self.first_chunk = false;

        let host = self.host.clone();
        let reply = self
            .rt
            .block_on(async move {
                host.call(
                    "music.pcm",
                    json!({"first": is_first, "pcm": b64}),
                    Duration::from_secs(3),
                )
                .await
            })
            .unwrap_or(Value::Null);

        if self.cancel.load(Ordering::Relaxed) {
            return Err("cancelled".into());
        }

        let bt_dev = reply.get("device").and_then(Value::as_str);
        if reply.get("active").and_then(Value::as_bool) == Some(true) {
            if let Some(p_b64) = reply.get("pcm").and_then(Value::as_str)
                && !p_b64.is_empty()
                && let Ok(decoded) = B64.decode(p_b64)
            {
                self.aplay
                    .write_pcm(&decoded, bt_dev)
                    .map_err(|e| format!("ALSA: {e}"))?;
            }
        } else {
            self.aplay
                .write_pcm(&chunk, bt_dev)
                .map_err(|e| format!("ALSA: {e}"))?;
        }

        let pos_sec = self.start_sec + (self.frames_emitted as f64 / TARGET_RATE as f64);
        self.pos_ms.store((pos_sec * 1000.0) as u64, Ordering::Relaxed);
        if self.last_state_push.elapsed() >= Duration::from_secs(1) {
            self.last_state_push = Instant::now();
            (self.on_progress)(pos_sec);
        }
        Ok(())
    }

    fn finish(&mut self) {
        if !self.cancel.load(Ordering::Relaxed) {
            let _ = self.flush_chunk();
            for _ in 0..20 {
                if self.cancel.load(Ordering::Relaxed) {
                    break;
                }
                let host = self.host.clone();
                let reply = self
                    .rt
                    .block_on(async move {
                        host.call(
                            "music.pcm",
                            json!({"first": false, "pcm": ""}),
                            Duration::from_secs(2),
                        )
                        .await
                    })
                    .unwrap_or(Value::Null);
                let bt_dev = reply.get("device").and_then(Value::as_str);
                if let Some(p_b64) = reply.get("pcm").and_then(Value::as_str)
                    && !p_b64.is_empty()
                    && let Ok(decoded) = B64.decode(p_b64)
                {
                    let _ = self.aplay.write_pcm(&decoded, bt_dev);
                }
                if reply.get("active").and_then(Value::as_bool) != Some(true) {
                    break;
                }
            }
        } else {
            let host = self.host.clone();
            self.rt.spawn(async move {
                let _ = host
                    .call("music.pcm", json!({"first": false, "pcm": ""}), Duration::from_millis(300))
                    .await;
            });
        }
        self.aplay.close();
    }
}

fn decode_media_source(
    source: Box<dyn MediaSource>,
    mime_type: &str,
    codecs: &str,
    start_sec: f64,
    pipe: &mut PcmPipeline,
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
        .map_err(|e| format!("Декодер probe: {e}"))?;

    let mut format = probed.format;
    let track = format
        .tracks()
        .iter()
        .find(|t| t.codec_params.codec != CODEC_TYPE_NULL)
        .ok_or("Не найдена аудиодорожка")?
        .clone();
    let track_id = track.id;

    if start_sec > 0.5 {
        let _ = format.seek(
            SeekMode::Coarse,
            SeekTo::Time {
                time: Time::from(start_sec),
                track_id: Some(track_id),
            },
        );
    }

    let mut decoder = symphonia::default::get_codecs()
        .make(&track.codec_params, &DecoderOptions::default())
        .map_err(|e| format!("Инициализация кодека: {e}"))?;

    let mut sample_buf: Option<SampleBuffer<f32>> = None;

    loop {
        if pipe.cancel.load(Ordering::Relaxed) {
            return Err("cancelled".into());
        }
        let packet = match format.next_packet() {
            Ok(p) => p,
            Err(SymError::IoError(e)) if e.kind() == io::ErrorKind::UnexpectedEof => break,
            Err(SymError::ResetRequired) => {
                decoder.reset();
                continue;
            }
            Err(e) => {
                if pipe.cancel.load(Ordering::Relaxed) {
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
                    pipe.push_samples(spec.rate, spec.channels.count(), sb.samples())?;
                }
            }
            Err(SymError::DecodeError(_)) => continue,
            Err(SymError::IoError(e)) if e.kind() == io::ErrorKind::UnexpectedEof => break,
            Err(e) => return Err(format!("Ошибка декодирования: {e}")),
        }
    }

    Ok(())
}

pub enum PlaybackDone {
    Ended,
    Cancelled,
    Error(String),
}

struct ActiveJob {
    cancel: Arc<AtomicBool>,
    aplay_pid: Arc<AtomicU32>,
    handle: tokio::task::JoinHandle<()>,
}

pub struct AudioPlayer {
    gain: Arc<AtomicU32>,
    pos_ms: Arc<AtomicU64>,
    generation: AtomicU64,
    active: Mutex<Option<ActiveJob>>,
}

impl AudioPlayer {
    pub fn new() -> Self {
        Self {
            gain: Arc::new(AtomicU32::new(0.475f32.to_bits())),
            pos_ms: Arc::new(AtomicU64::new(0)),
            generation: AtomicU64::new(0),
            active: Mutex::new(None),
        }
    }

    pub fn set_gain(&self, v: f32) {
        let clamped = if v.is_finite() { v.clamp(0.0, 1.0) } else { 0.475 };
        self.gain.store(clamped.to_bits(), Ordering::Relaxed);
    }

    pub fn pos_sec(&self) -> f64 {
        self.pos_ms.load(Ordering::Relaxed) as f64 / 1000.0
    }

    /// Immediately stops playback and kills `aplay` lock-free so PCM is released within milliseconds.
    pub fn stop(&self) -> u64 {
        let new_gen = self.generation.fetch_add(1, Ordering::SeqCst) + 1;
        if let Some(job) = self.active.lock().unwrap().take() {
            job.cancel.store(true, Ordering::SeqCst);
            let pid = job.aplay_pid.swap(0, Ordering::SeqCst);
            #[cfg(unix)]
            if pid > 1 {
                unsafe {
                    libc::kill(pid as libc::pid_t, libc::SIGKILL);
                }
            }
            job.handle.abort();
        }
        new_gen
    }

    pub fn play(
        &self,
        tidal: Arc<TidalClient>,
        host: HostLink,
        track: Track,
        quality: String,
        start_sec: f64,
        on_progress: Arc<dyn Fn(u64, f64) + Send + Sync>,
        on_done: Arc<dyn Fn(u64, PlaybackDone) + Send + Sync>,
    ) -> u64 {
        let my_gen = self.stop();
        self.pos_ms.store((start_sec.max(0.0) * 1000.0) as u64, Ordering::Relaxed);

        let cancel = Arc::new(AtomicBool::new(false));
        let aplay_pid = Arc::new(AtomicU32::new(0));
        let gain = self.gain.clone();
        let pos_ms = self.pos_ms.clone();
        let cancel_bg = cancel.clone();
        let pid_bg = aplay_pid.clone();

        let handle = tokio::spawn(async move {
            let plan = match tidal.get_stream_plan(&track.id, &quality).await {
                Ok(p) => p,
                Err(e) => {
                    if !cancel_bg.load(Ordering::Relaxed) {
                        on_done(my_gen, PlaybackDone::Error(e));
                    }
                    return;
                }
            };
            if cancel_bg.load(Ordering::Relaxed) {
                return;
            }
            let rt = tokio::runtime::Handle::current();
            let stream_client = tidal.stream_client();
            let cancel_blk = cancel_bg.clone();
            let prog_cb = on_progress.clone();

            let result = tokio::task::spawn_blocking(move || {
                let mut pipe = PcmPipeline {
                    rt: rt.clone(),
                    host,
                    cancel: cancel_blk.clone(),
                    gain,
                    pos_ms,
                    aplay: AplayHandle::new(pid_bg),
                    resampler: Resampler::default(),
                    pcm_accum: Vec::with_capacity(CHUNK_BYTES * 2),
                    stereo_tmp: Vec::with_capacity(4096),
                    resampled_tmp: Vec::with_capacity(4096),
                    first_chunk: true,
                    frames_emitted: 0,
                    start_sec: start_sec.max(0.0),
                    last_state_push: Instant::now(),
                    on_progress: Arc::new(move |pos| prog_cb(my_gen, pos)),
                };

                let decode_res = match plan {
                    StreamPlan::DirectUrl {
                        url,
                        mime_type,
                        codecs,
                        ..
                    } => {
                        match HttpSeekableSource::open(rt.clone(), stream_client, url, cancel_blk.clone()) {
                            Ok(src) => decode_media_source(Box::new(src), &mime_type, &codecs, start_sec, &mut pipe),
                            Err(e) => Err(format!("Открытие потока: {e}")),
                        }
                    }
                    StreamPlan::DashSegments {
                        init_url,
                        segments,
                        mime_type,
                        codecs,
                        ..
                    } => {
                        let init_res = rt.block_on(async {
                            let r = stream_client.get(&init_url).send().await.map_err(|e| e.to_string())?;
                            if !r.status().is_success() {
                                return Err(format!("DASH init HTTP {}", r.status()));
                            }
                            r.bytes().await.map(|b| b.to_vec()).map_err(|e| e.to_string())
                        });
                        match init_res {
                            Err(e) => Err(e),
                            Ok(init_bytes) => {
                                let mut acc_sec = 0.0;
                                let mut seg_idx = 0usize;
                                while seg_idx < segments.len() && acc_sec + segments[seg_idx].1 < start_sec {
                                    acc_sec += segments[seg_idx].1;
                                    seg_idx += 1;
                                }
                                pipe.start_sec = acc_sec;
                                let mut err_out = Ok(());
                                for (seg_url, _) in segments.iter().skip(seg_idx) {
                                    if cancel_blk.load(Ordering::Relaxed) {
                                        err_out = Err("cancelled".into());
                                        break;
                                    }
                                    let seg_bytes = rt.block_on(async {
                                        let r = stream_client.get(seg_url).send().await.map_err(|e| e.to_string())?;
                                        if !r.status().is_success() {
                                            return Err(format!("DASH seg HTTP {}", r.status()));
                                        }
                                        r.bytes().await.map(|b| b.to_vec()).map_err(|e| e.to_string())
                                    });
                                    match seg_bytes {
                                        Ok(sb) => {
                                            let mut combined = Vec::with_capacity(init_bytes.len() + sb.len());
                                            combined.extend_from_slice(&init_bytes);
                                            combined.extend_from_slice(&sb);
                                            if let Err(e) = decode_media_source(
                                                Box::new(Cursor::new(combined)),
                                                &mime_type,
                                                &codecs,
                                                0.0,
                                                &mut pipe,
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

                pipe.finish();
                decode_res
            })
            .await;

            if cancel_bg.load(Ordering::Relaxed) {
                on_done(my_gen, PlaybackDone::Cancelled);
                return;
            }
            match result {
                Ok(Ok(())) => on_done(my_gen, PlaybackDone::Ended),
                Ok(Err(e)) if e == "cancelled" => on_done(my_gen, PlaybackDone::Cancelled),
                Ok(Err(e)) => on_done(my_gen, PlaybackDone::Error(e)),
                Err(e) => on_done(my_gen, PlaybackDone::Error(format!("Поток декодирования: {e}"))),
            }
        });

        *self.active.lock().unwrap() = Some(ActiveJob {
            cancel,
            aplay_pid,
            handle,
        });
        my_gen
    }
}
