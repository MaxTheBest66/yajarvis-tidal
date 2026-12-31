mod player;
mod resolver;
mod tidal;

use jarvis_plugin_sdk::{Map, Plugin, Response, Value, json, process::{self, HostLink}};
use player::{AudioPlayer, PlaybackDone};
use rand::seq::SliceRandom;
use std::{
    collections::{HashSet, VecDeque},
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

/// How long a fetched liked-IDs set is trusted before re-checking Tidal.
const LIKED_TTL: Duration = Duration::from_secs(15 * 60);
/// Back-off after a failed liked-IDs fetch (e.g. 429), so skipping never hammers Tidal.
const LIKED_RETRY: Duration = Duration::from_secs(90);
use tidal::{TidalClient, Track, now_ms};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Idle,
    Loading,
    Playing,
    Paused,
}

struct PlayerState {
    phase: Phase,
    track: Track,
    pos: f64,
    dur: f64,
    generation: u64,
    consecutive_errors: u8,
    track_retries: u8,
    error: String,
    queue: VecDeque<Track>,
    related: VecDeque<Track>,
    prev_stack: Vec<Track>,
    played: Vec<Track>,
    history: Vec<Track>,
    liked_ids: HashSet<String>,
    liked_loaded_at: Option<Instant>,
    liked_failed_at: Option<Instant>,
    radio: bool,
    wave_mode: bool,
    playlist: bool,
    shuffled: bool,
    liked_session: bool,
    is_repeat: bool,
    repeat_all: bool,
    quality: String,
    proxy_url: String,
}

impl Default for PlayerState {
    fn default() -> Self {
        Self {
            phase: Phase::Idle,
            track: Track::empty(),
            pos: 0.0,
            dur: 0.0,
            generation: 0,
            consecutive_errors: 0,
            track_retries: 0,
            error: String::new(),
            queue: VecDeque::new(),
            related: VecDeque::new(),
            prev_stack: Vec::new(),
            played: Vec::new(),
            history: Vec::new(),
            liked_ids: HashSet::new(),
            liked_loaded_at: None,
            liked_failed_at: None,
            radio: true,
            wave_mode: false,
            playlist: false,
            shuffled: false,
            liked_session: false,
            is_repeat: false,
            repeat_all: false,
            quality: "LOSSLESS".into(),
            proxy_url: String::new(),
        }
    }
}

impl PlayerState {
    fn is_playing(&self) -> bool {
        matches!(self.phase, Phase::Playing | Phase::Loading)
    }

    fn is_active(&self) -> bool {
        self.phase != Phase::Idle && !self.track.id.is_empty()
    }

    fn liked_fresh(&self) -> bool {
        self.liked_loaded_at.is_some_and(|at| at.elapsed() < LIKED_TTL)
    }

    fn set_liked_ids(&mut self, ids: impl IntoIterator<Item = String>) {
        self.liked_ids = ids.into_iter().collect();
        self.liked_loaded_at = Some(Instant::now());
        self.liked_failed_at = None;
    }

    fn current_liked(&self) -> bool {
        !self.track.id.is_empty() && self.liked_ids.contains(&self.track.id)
    }

    fn remote_state(&self, pcm_released: Option<bool>) -> Value {
        let active = self.is_active();
        let status = match self.phase {
            Phase::Idle => {
                if !self.error.is_empty() {
                    self.error.clone()
                } else {
                    "Сейчас ничего не играет".into()
                }
            }
            Phase::Loading => format!("Загружаю Tidal: «{}»", self.track.title),
            Phase::Paused => format!("На паузе «{}»", self.track.title),
            Phase::Playing => format!("Играет «{}»", self.track.title),
        };
        // The assistant learns about the like from the status ("что играет").
        let status = if matches!(self.phase, Phase::Playing | Phase::Paused) && self.current_liked() {
            format!("{status} (лайк уже стоит, трек в «Мне нравится»)")
        } else {
            status
        };
        let dur = if active {
            if self.dur > 0.0 { self.dur } else { self.track.duration }
        } else {
            0.0
        };
        let mut st = json!({
            "playing": self.is_playing(),
            "active": active,
            "paused": self.phase == Phase::Paused,
            "proposal": false,
            "personal_search": false,
            "repeat": self.is_repeat,
            "cur": if active { json!(self.track) } else { json!(Track::empty()) },
            "pos": if active { (self.pos * 10.0).round() / 10.0 } else { 0.0 },
            "dur": dur,
            "status": status,
        });
        if let Some(rel) = pcm_released {
            st["pcm_released"] = json!(rel);
        }
        st
    }

    fn snapshot(&self) -> Value {
        let active = self.is_active();
        let mut next_list: Vec<Track> = self.queue.iter().take(50).cloned().collect();
        if next_list.len() < 50 && (self.radio || self.wave_mode) {
            for t in &self.related {
                next_list.push(t.clone());
                if next_list.len() >= 50 {
                    break;
                }
            }
        }
        let liked_list: Vec<String> = self.liked_ids.iter().cloned().collect();
        let hist: Vec<Track> = self.history.iter().take(30).cloned().collect();
        let tr = if active { self.track.clone() } else { Track::empty() };
        let dur = if active {
            if self.dur > 0.0 { self.dur } else { tr.duration }
        } else {
            0.0
        };
        json!({
            "source": "tidal",
            "source_name": "Tidal",
            "playing": self.is_playing(),
            "paused": self.phase == Phase::Paused,
            "loading": self.phase == Phase::Loading,
            "track": tr,
            "album": if active { tr.album.as_str() } else { "" },
            "cover": if active { tr.art.as_str() } else { "" },
            "link": if active { tr.url.as_str() } else { "" },
            "pos": if active { self.pos } else { 0.0 },
            "dur": dur,
            "next": next_list,
            "queue": self.queue.len(),
            "wave": self.wave_mode,
            "can_reorder": true,
            "repeat_mode": if self.is_repeat { "one" } else if self.repeat_all { "all" } else { "off" },
            "radio": self.radio,
            "repeat": self.is_repeat,
            "liked": active && !tr.id.is_empty() && self.liked_ids.contains(&tr.id),
            "can_like": true,
            "liked_ids": liked_list,
            "history": hist,
            "error": self.error,
        })
    }

    fn push_history(&mut self, tr: &Track, history_path: &PathBuf) {
        if tr.id.is_empty() {
            return;
        }
        let mut entry = tr.clone();
        entry.updated = Some(now_ms());
        self.history.retain(|x| x.id != entry.id);
        self.history.insert(0, entry);
        self.history.truncate(30);
        if let Ok(bytes) = serde_json::to_vec(&self.history) {
            let _ = std::fs::write(history_path, bytes);
        }
    }
}

struct TidalPlugin {
    host: HostLink,
    tidal: Arc<TidalClient>,
    audio: Arc<AudioPlayer>,
    state: Arc<Mutex<PlayerState>>,
    state_tx: tokio::sync::watch::Sender<Option<Value>>,
    history_path: PathBuf,
    liked_lock: tokio::sync::Mutex<()>,
}

impl TidalPlugin {
    /// Makes sure liked IDs are known: at most one lightweight request per TTL,
    /// coalesced, with back-off after errors. Returns true if the set is loaded.
    async fn ensure_liked_ids(self: &Arc<Self>) -> bool {
        let need = |st: &PlayerState| {
            !st.liked_fresh() && st.liked_failed_at.is_none_or(|at| at.elapsed() >= LIKED_RETRY)
        };
        {
            let st = self.state.lock().unwrap();
            if !need(&st) {
                return st.liked_loaded_at.is_some();
            }
        }
        let _guard = self.liked_lock.lock().await;
        {
            let st = self.state.lock().unwrap();
            if !need(&st) {
                return st.liked_loaded_at.is_some();
            }
        }
        if !self.tidal.session().is_logged_in() {
            return false;
        }
        match self.tidal.get_favorite_track_ids().await {
            Ok(ids) => {
                self.state.lock().unwrap().set_liked_ids(ids);
                true
            }
            Err(e) => {
                eprintln!("tidal: liked ids check failed: {e}");
                let mut st = self.state.lock().unwrap();
                st.liked_failed_at = Some(Instant::now());
                st.liked_loaded_at.is_some()
            }
        }
    }

    fn new(settings: &Map<String, Value>, host: HostLink) -> Result<Arc<Self>, String> {
        let data_dir = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
        let session_path = data_dir.join("session.json");
        let history_path = data_dir.join("history.json");

        let mut st = PlayerState::default();
        apply_settings(&mut st, settings);

        if history_path.is_file()
            && let Ok(raw) = std::fs::read_to_string(&history_path)
            && let Ok(hist) = serde_json::from_str::<Vec<Track>>(&raw)
        {
            st.history = hist;
        }

        let (state_tx, mut state_rx) = tokio::sync::watch::channel::<Option<Value>>(None);
        let host_bg = host.clone();
        tokio::spawn(async move {
            while state_rx.changed().await.is_ok() {
                let latest = state_rx.borrow_and_update().clone();
                if let Some(val) = latest {
                    let _ = host_bg.call("music.state", val, Duration::from_secs(2)).await;
                }
            }
        });

        let tidal = Arc::new(TidalClient::new(session_path, st.proxy_url.clone())?);
        Ok(Arc::new(Self {
            host,
            tidal,
            audio: Arc::new(AudioPlayer::new()),
            state: Arc::new(Mutex::new(st)),
            state_tx,
            history_path,
            liked_lock: tokio::sync::Mutex::new(()),
        }))
    }

    fn push_state(self: &Arc<Self>) {
        let st = self.state.lock().unwrap().remote_state(None);
        let _ = self.state_tx.send(Some(st));
    }

    async fn halt(self: &Arc<Self>, pause_only: bool) {
        {
            let cur_pos = self.audio.pos_sec();
            let pre_gen = self.audio.bump_generation();
            let mut st = self.state.lock().unwrap();
            st.generation = pre_gen;
            if pause_only && !st.track.id.is_empty() {
                st.pos = cur_pos.max(st.pos);
                st.phase = Phase::Paused;
            } else {
                st.phase = Phase::Idle;
                st.pos = 0.0;
                st.dur = 0.0;
            }
            let _ = self.state_tx.send(Some(st.remote_state(None)));
        }
        let new_gen = self.audio.stop_and_wait().await;
        let final_pos = self.audio.pos_sec();
        let mut st = self.state.lock().unwrap();
        if self.audio.current_generation() == new_gen {
            st.generation = new_gen;
            if pause_only && !st.track.id.is_empty() {
                st.pos = final_pos.max(st.pos);
                st.phase = Phase::Paused;
            } else {
                st.phase = Phase::Idle;
                st.pos = 0.0;
                st.dur = 0.0;
            }
            let _ = self.state_tx.send(Some(st.remote_state(None)));
        }
    }

    fn halt_sync(self: &Arc<Self>) {
        let new_gen = self.audio.stop_sync();
        let mut st = self.state.lock().unwrap();
        st.generation = new_gen;
        st.phase = Phase::Idle;
        st.pos = 0.0;
        st.dur = 0.0;
    }

    fn start_track<'a>(
        self: &'a Arc<Self>,
        tr: Track,
        start_sec: f64,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Track> + Send + 'a>> {
        self.start_track_inner(tr, start_sec, false)
    }

    fn start_track_inner<'a>(
        self: &'a Arc<Self>,
        tr: Track,
        start_sec: f64,
        is_retry: bool,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Track> + Send + 'a>> {
        Box::pin(async move {
        let gen_id = self.audio.stop_and_wait().await;
        let quality = {
            let mut st = self.state.lock().unwrap();
            if self.audio.current_generation() != gen_id {
                return tr;
            }
            let same_track = !tr.id.is_empty() && st.track.id == tr.id;
            if !is_retry && !same_track {
                st.track_retries = 0;
            }
            st.generation = gen_id;
            st.error.clear();
            st.track = tr.clone();
            st.pos = start_sec.max(0.0);
            st.dur = tr.duration;
            st.phase = Phase::Loading;
            st.push_history(&tr, &self.history_path);
            st.quality.clone()
        };

        // Like check before the track starts: from cache, or one background request per TTL.
        {
            let me = self.clone();
            let tid = tr.id.clone();
            tokio::spawn(async move {
                let fresh_before = me.state.lock().unwrap().liked_fresh();
                if me.ensure_liked_ids().await {
                    let (liked, same) = {
                        let st = me.state.lock().unwrap();
                        (st.liked_ids.contains(&tid), st.track.id == tid)
                    };
                    if same {
                        eprintln!("tidal: like check track={tid} liked={liked}");
                        if !fresh_before {
                            me.push_state();
                        }
                    }
                }
            });
        }

        let me_prog = self.clone();
        let on_progress = Arc::new(move |gen_id: u64, pos_sec: f64| {
            let mut st = me_prog.state.lock().unwrap();
            if st.generation != gen_id || !st.is_playing() {
                return;
            }
            st.consecutive_errors = 0;
            st.phase = Phase::Playing;
            st.pos = pos_sec;
            let _ = me_prog.state_tx.send(Some(st.remote_state(None)));
        });

        let me_done = self.clone();
        let on_done = Arc::new(move |gen_id: u64, outcome: PlaybackDone| {
            let me = me_done.clone();
            tokio::spawn(async move {
                {
                    let st = me.state.lock().unwrap();
                    if st.generation != gen_id {
                        return;
                    }
                }
                match outcome {
                    PlaybackDone::Cancelled => {}
                    PlaybackDone::Ended => {
                        if let Err(e) = me.advance_next(false).await {
                            eprintln!("tidal advance_next err: {e}");
                            let mut st = me.state.lock().unwrap();
                            if st.generation == gen_id {
                                st.phase = Phase::Idle;
                                st.error = e;
                            }
                            drop(st);
                            me.push_state();
                        }
                    }
                    PlaybackDone::Error(err) => {
                        eprintln!("tidal playback error: {err}");
                        if err.contains("429") {
                            let mut st = me.state.lock().unwrap();
                            if st.generation == gen_id {
                                st.error = err;
                                st.phase = Phase::Idle;
                            }
                            drop(st);
                            me.push_state();
                            return;
                        }
                        let retry_same = {
                            let mut st = me.state.lock().unwrap();
                            if st.generation != gen_id {
                                return;
                            }
                            st.error = err.clone();
                            if st.pos >= 5.0 && st.track_retries == 0 && !st.track.id.is_empty() {
                                st.track_retries = 1;
                                Some((st.track.clone(), st.pos))
                            } else {
                                None
                            }
                        };
                        if let Some((tr, pos)) = retry_same {
                            eprintln!("tidal: mid-track error at {pos:.1}s ({err}), retrying same track once");
                            let _ = me.start_track_inner(tr, pos, true).await;
                            return;
                        }
                        let should_advance = {
                            let mut st = me.state.lock().unwrap();
                            if st.generation != gen_id {
                                return;
                            }
                            st.consecutive_errors = st.consecutive_errors.saturating_add(1);
                            st.consecutive_errors < 3
                        };
                        if !should_advance || me.advance_next(false).await.is_err() {
                            let mut st = me.state.lock().unwrap();
                            if st.generation == gen_id {
                                st.phase = Phase::Idle;
                            }
                            drop(st);
                            me.push_state();
                        }
                    }
                }
            });
        });

        let started = self
            .audio
            .start_with_gen(
                gen_id,
                self.tidal.clone(),
                self.host.clone(),
                tr.clone(),
                quality,
                start_sec,
                on_progress,
                on_done,
            )
            .await;
        if started {
            self.push_state();
        } else {
            let mut st = self.state.lock().unwrap();
            if st.generation == gen_id && st.phase == Phase::Loading {
                st.phase = Phase::Idle;
            }
        }
        tr
        })
    }

    async fn fetch_radio_for(self: &Arc<Self>, track_id: &str) {
        if track_id.is_empty() {
            return;
        }
        let Ok(tracks) = self.tidal.get_track_radio(track_id, 25).await else { return };
        let mut st = self.state.lock().unwrap();
        let mut seen: HashSet<String> = HashSet::new();
        seen.insert(track_id.to_string());
        for t in &st.queue {
            seen.insert(t.id.clone());
        }
        for t in &st.prev_stack {
            seen.insert(t.id.clone());
        }
        st.related.clear();
        for tr in tracks {
            if !tr.id.is_empty() && seen.insert(tr.id.clone()) {
                st.related.push_back(tr);
            }
        }
    }

    async fn begin_batch(
        self: &Arc<Self>,
        mut tracks: Vec<Track>,
        shuffle: bool,
        queue_only: bool,
        index: Option<usize>,
        playlist: bool,
        wave: bool,
        radio_override: Option<bool>,
        liked_session: bool,
    ) -> Result<Track, String> {
        if tracks.is_empty() {
            return Err("Нет доступных треков".into());
        }
        if shuffle && index.is_some() {
            let mut rng = rand::thread_rng();
            tracks.shuffle(&mut rng);
        } else if shuffle {
            let avoid: HashSet<String> = {
                let st = self.state.lock().unwrap();
                let mut a = HashSet::new();
                if !st.track.id.is_empty() {
                    a.insert(st.track.id.clone());
                }
                for h in st.history.iter().take(5) {
                    if !h.id.is_empty() {
                        a.insert(h.id.clone());
                    }
                }
                a
            };
            shuffle_avoiding_recent(&mut tracks, &avoid);
        }
        if queue_only {
            let need_start = {
                let mut st = self.state.lock().unwrap();
                for t in tracks {
                    st.queue.push_back(t);
                }
                !st.is_active()
            };
            if need_start {
                let first = self.state.lock().unwrap().queue.pop_front().unwrap();
                self.state.lock().unwrap().consecutive_errors = 0;
                return Ok(self.start_track(first, 0.0).await);
            }
            return Ok(self.state.lock().unwrap().track.clone());
        }

        let total = tracks.len();
        let start_idx = index.unwrap_or(0).min(tracks.len().saturating_sub(1));
        let first = tracks[start_idx].clone();
        let (need_radio, queued_len) = {
            let mut st = self.state.lock().unwrap();
            if !st.track.id.is_empty() {
                let prev = st.track.clone();
                st.prev_stack.push(prev);
                if st.prev_stack.len() > 40 {
                    st.prev_stack.remove(0);
                }
            }
            st.played = tracks[..start_idx].to_vec();
            st.queue = tracks[start_idx + 1..].iter().cloned().collect();
            st.related.clear();
            st.consecutive_errors = 0;
            st.playlist = playlist;
            st.wave_mode = wave;
            st.shuffled = shuffle;
            st.liked_session = liked_session;
            if let Some(r) = radio_override {
                st.radio = r;
            }
            (st.queue.is_empty() && (st.radio || st.wave_mode), st.queue.len())
        };

        if liked_session {
            eprintln!(
                "tidal: liked batch count={total} queued={queued_len} shuffle={shuffle} first={}",
                first.title
            );
        }

        let played = self.start_track(first, 0.0).await;
        if need_radio {
            let me = self.clone();
            let tid = played.id.clone();
            tokio::spawn(async move {
                me.fetch_radio_for(&tid).await;
            });
        }
        Ok(played)
    }

    async fn advance_next(self: &Arc<Self>, manual: bool) -> Result<Option<Track>, String> {
        let (repeat_one, cur_tr) = {
            let mut st = self.state.lock().unwrap();
            if manual {
                st.consecutive_errors = 0;
            }
            (st.is_repeat, st.track.clone())
        };
        if !manual && repeat_one && !cur_tr.id.is_empty() {
            return Ok(Some(self.start_track(cur_tr, 0.0).await));
        }

        let next_from_queue = {
            let mut st = self.state.lock().unwrap();
            if !st.track.id.is_empty() {
                let prev = st.track.clone();
                st.prev_stack.push(prev.clone());
                if st.prev_stack.len() > 40 {
                    st.prev_stack.remove(0);
                }
                if st.playlist || st.repeat_all || st.liked_session {
                    st.played.push(prev);
                }
            }
            if let Some(nxt) = st.queue.pop_front() {
                Some((
                    nxt,
                    st.queue.is_empty()
                        && !st.liked_session
                        && st.related.is_empty()
                        && (st.radio || st.wave_mode),
                ))
            } else if st.repeat_all && !st.liked_session && !st.played.is_empty() {
                let mut loop_v: Vec<Track> = st.played.drain(..).collect();
                if st.shuffled && loop_v.len() > 1 {
                    let mut avoid = HashSet::new();
                    if !cur_tr.id.is_empty() {
                        avoid.insert(cur_tr.id.clone());
                    }
                    shuffle_avoiding_recent(&mut loop_v, &avoid);
                }
                let mut loop_q: VecDeque<Track> = loop_v.into();
                let first = loop_q.pop_front().unwrap();
                st.queue = loop_q;
                Some((first, false))
            } else {
                None
            }
        };

        if let Some((nxt, fetch_rad)) = next_from_queue {
            let tr = self.start_track(nxt, 0.0).await;
            if fetch_rad {
                let me = self.clone();
                let tid = tr.id.clone();
                tokio::spawn(async move {
                    me.fetch_radio_for(&tid).await;
                });
            }
            return Ok(Some(tr));
        }

        let is_liked_session = self.state.lock().unwrap().liked_session;
        if is_liked_session {
            let mut refill = match self.tidal.get_all_favorite_tracks(true).await {
                Ok(tracks) if !tracks.is_empty() => tracks,
                _ => self.state.lock().unwrap().played.clone(),
            };
            if !refill.is_empty() {
                let mut avoid = HashSet::new();
                if !cur_tr.id.is_empty() {
                    avoid.insert(cur_tr.id.clone());
                }
                shuffle_avoiding_recent(&mut refill, &avoid);
                let total = refill.len();
                let first = refill.remove(0);
                {
                    let mut st = self.state.lock().unwrap();
                    let ids: Vec<String> = refill.iter().map(|t| t.id.clone()).chain(std::iter::once(first.id.clone())).collect();
                    st.set_liked_ids(ids);
                    st.played.clear();
                    st.queue = refill.into();
                    st.shuffled = true;
                }
                let tr = self.start_track(first, 0.0).await;
                eprintln!("tidal: refilled liked queue count={total} next={}", tr.title);
                return Ok(Some(tr));
            }
        }

        let (want_radio, prev_id, has_related) = {
            let st = self.state.lock().unwrap();
            (st.radio || st.wave_mode, st.track.id.clone(), !st.related.is_empty())
        };
        if want_radio {
            if !has_related && !prev_id.is_empty() {
                self.fetch_radio_for(&prev_id).await;
            }
            let next_rel = {
                let mut st = self.state.lock().unwrap();
                let nxt = st.related.pop_front();
                let low = st.related.len() < 3;
                (nxt, low)
            };
            if let (Some(nxt), low) = next_rel {
                let tr = self.start_track(nxt, 0.0).await;
                if low {
                    let me = self.clone();
                    let tid = tr.id.clone();
                    tokio::spawn(async move {
                        me.fetch_radio_for(&tid).await;
                    });
                }
                return Ok(Some(tr));
            }
        }

        self.halt(false).await;
        self.push_state();
        Ok(None)
    }

    async fn play_exact_song(self: &Arc<Self>, query: &str) -> Result<Track, String> {
        let q = resolver::clean_song_query(query);
        if q.is_empty() {
            return Err("Укажите название песни или исполнителя".into());
        }
        let tracks = resolver::search_tracks_smart(&self.tidal, &q, 15).await?;
        let first = tracks
            .into_iter()
            .next()
            .ok_or_else(|| format!("Ничего не нашёл в Tidal по запросу «{q}»"))?;
        self.begin_batch(vec![first], false, false, None, false, false, None, false)
            .await
    }

    async fn start_autoplay(self: &Arc<Self>) -> Result<(Track, String), String> {
        let (title, tracks) = self.tidal.get_autoplay(25).await?;
        if tracks.is_empty() {
            return Err("Не удалось подобрать треки в Tidal".into());
        }
        let tr = self
            .begin_batch(tracks, false, false, None, false, true, Some(true), false)
            .await?;
        Ok((tr, title))
    }

    async fn shuffle_active_queue(self: &Arc<Self>) -> String {
        let (active, cur_id, need_radio) = {
            let mut st = self.state.lock().unwrap();
            if !st.is_active() {
                return "Сейчас ничего не играет. Вызови play_music с query «мои лайки вперемешку» или «плейлист <название> вперемешку».".into();
            }
            let total = st.queue.len() + st.related.len();
            if total > 1 {
                let mut rng = rand::thread_rng();
                if st.queue.len() > 1 {
                    let mut v: Vec<Track> = st.queue.drain(..).collect();
                    v.shuffle(&mut rng);
                    st.queue = v.into();
                }
                if st.related.len() > 1 {
                    let mut v: Vec<Track> = st.related.drain(..).collect();
                    v.shuffle(&mut rng);
                    st.related = v.into();
                }
                return "Перемешал очередь воспроизведения в Tidal.".into();
            }
            st.radio = true;
            (true, st.track.id.clone(), !st.track.id.is_empty())
        };
        if active && need_radio {
            self.fetch_radio_for(&cur_id).await;
            let mut st = self.state.lock().unwrap();
            if st.related.len() > 1 {
                let mut rng = rand::thread_rng();
                let mut v: Vec<Track> = st.related.drain(..).collect();
                v.shuffle(&mut rng);
                st.related = v.into();
            }
            return "Включил случайную подборку похожих треков в Tidal.".into();
        }
        "Не удалось перемешать очередь в Tidal.".into()
    }

    fn ok_reply(self: &Arc<Self>, value: Value, pcm_released: Option<bool>) -> Result<Value, String> {
        let state = self.state.lock().unwrap().remote_state(pcm_released);
        Ok(json!({ "state": state, "value": value }))
    }

    async fn handle_music(self: &Arc<Self>, params: Value) -> Result<Value, String> {
        let op = params["op"].as_str().unwrap_or("").trim();
        let args = params.get("args").cloned().unwrap_or(Value::Null);

        match op {
            "state" | "status" => {
                let st = self.state.lock().unwrap().remote_state(None);
                Ok(json!({ "state": st, "value": st }))
            }
            "snapshot" => {
                let snap = self.state.lock().unwrap().snapshot();
                self.ok_reply(snap, None)
            }
            "play" => {
                let raw_q = args["query"].as_str().unwrap_or("").trim();
                if args["autoplay"].as_bool() == Some(true) || resolver::is_wave_query(raw_q) {
                    let (tr, _) = self.start_autoplay().await?;
                    let mut val = json!(tr);
                    val["track"] = json!(tr);
                    val["wave"] = json!(true);
                    return self.ok_reply(val, None);
                }

                let (q_no_shuf, mut shuffle) = resolver::extract_shuffle(raw_q);
                if args["shuffle"].as_bool() == Some(true) {
                    shuffle = true;
                }

                // 1. Explicit song keyword -> ALWAYS exact track search!
                let (song_q, is_song) = resolver::strip_song_keyword(&q_no_shuf);
                if is_song && !song_q.is_empty() {
                    let tr = self.play_exact_song(&song_q).await?;
                    return self.ok_reply(json!(tr), None);
                }

                // 2. Liked tracks (always load ALL and shuffle on voice/play even if host passes shuffle=false)
                if resolver::is_liked_query(&q_no_shuf) {
                    let tracks = self.tidal.get_all_favorite_tracks(false).await?;
                    if tracks.is_empty() {
                        return Err("В избранном Tidal пока нет треков".into());
                    }
                    {
                        let mut st = self.state.lock().unwrap();
                        st.set_liked_ids(tracks.iter().map(|t| t.id.clone()));
                    }
                    let tr = self
                        .begin_batch(tracks, true, false, None, true, false, None, true)
                        .await?;
                    return self.ok_reply(json!(tr), None);
                }

                // 3. Explicit collection intent (album, playlist, mix, artist/band)
                let mut fallback_q = q_no_shuf.clone();
                if let Some((kind, col_q)) = resolver::detect_collection_intent(&q_no_shuf)
                    && !col_q.is_empty()
                {
                    fallback_q = col_q.clone();
                    if kind == "artist" {
                        if let Some(res) = resolver::resolve_collection(&self.tidal, &col_q, "artist", false, 58.0, true, false).await? {
                            let tr = self.begin_batch(res.tracks, shuffle, false, None, true, false, None, false).await?;
                            let mut v = json!(tr);
                            v["track"] = json!(tr);
                            v["playlist"] = json!(res.title);
                            return self.ok_reply(v, None);
                        }
                        if let Some(res) = resolver::resolve_collection(&self.tidal, &col_q, "album", false, 58.0, false, true).await? {
                            let tr = self.begin_batch(res.tracks, shuffle, false, None, true, false, None, false).await?;
                            let mut v = json!(tr);
                            v["track"] = json!(tr);
                            v["playlist"] = json!(res.title);
                            return self.ok_reply(v, None);
                        }
                        if let Some(res) = resolver::resolve_collection(&self.tidal, &col_q, "artist", false, 58.0, false, false).await? {
                            let tr = self.begin_batch(res.tracks, shuffle, false, None, true, false, None, false).await?;
                            let mut v = json!(tr);
                            v["track"] = json!(tr);
                            v["playlist"] = json!(res.title);
                            return self.ok_reply(v, None);
                        }
                    } else if let Some(res) = resolver::resolve_collection(&self.tidal, &col_q, kind, false, 58.0, false, false).await? {
                        let do_shuf = if res.is_liked { true } else { shuffle };
                        if res.is_liked {
                            let mut st = self.state.lock().unwrap();
                            st.set_liked_ids(res.tracks.iter().map(|t| t.id.clone()));
                        }
                        let tr = self.begin_batch(res.tracks, do_shuf, false, None, true, res.is_mix, None, res.is_liked).await?;
                        let mut v = json!(tr);
                        v["track"] = json!(tr);
                        v["playlist"] = json!(res.title);
                        if res.is_mix {
                            v["wave"] = json!(true);
                        }
                        return self.ok_reply(v, None);
                    }
                }

                // 4. Bare personal playlist/mix match (high confidence)
                if let Some(res) = resolver::resolve_collection(&self.tidal, &q_no_shuf, "playlist", true, 88.0, false, false).await? {
                    let do_shuf = if res.is_liked { true } else { shuffle };
                    if res.is_liked {
                        let mut st = self.state.lock().unwrap();
                        st.set_liked_ids(res.tracks.iter().map(|t| t.id.clone()));
                    }
                    let tr = self.begin_batch(res.tracks, do_shuf, false, None, true, res.is_mix, None, res.is_liked).await?;
                    let mut v = json!(tr);
                    v["track"] = json!(tr);
                    v["playlist"] = json!(res.title);
                    return self.ok_reply(v, None);
                }

                // 5. Bare band/artist match (top 40 popular tracks)
                if let Some(res) = resolver::resolve_collection(&self.tidal, &q_no_shuf, "artist", false, 58.0, true, false).await? {
                    let tr = self.begin_batch(res.tracks, shuffle, false, None, true, false, None, false).await?;
                    let mut v = json!(tr);
                    v["track"] = json!(tr);
                    v["playlist"] = json!(res.title);
                    return self.ok_reply(v, None);
                }

                // 6. Bare album match (multi-track albums)
                if let Some(res) = resolver::resolve_collection(&self.tidal, &q_no_shuf, "album", false, 58.0, false, true).await? {
                    let tr = self.begin_batch(res.tracks, shuffle, false, None, true, false, None, false).await?;
                    let mut v = json!(tr);
                    v["track"] = json!(tr);
                    v["playlist"] = json!(res.title);
                    return self.ok_reply(v, None);
                }

                // 7. Default exact track search
                let tr = self.play_exact_song(&fallback_q).await?;
                self.ok_reply(json!(tr), None)
            }
            "play_id" => {
                let id = args["id"].as_str().unwrap_or("").trim();
                if id.is_empty() {
                    return Err("Не указан id трека".into());
                }
                let tr = self.tidal.get_track(id).await?;
                let played = self.begin_batch(vec![tr], false, false, None, false, false, None, false).await?;
                self.ok_reply(json!(played), None)
            }
            "play_liked" => {
                let tracks = self.tidal.get_all_favorite_tracks(false).await?;
                if tracks.is_empty() {
                    return Err("В избранном Tidal нет треков".into());
                }
                {
                    let mut st = self.state.lock().unwrap();
                    st.set_liked_ids(tracks.iter().map(|t| t.id.clone()));
                }
                let index = args["index"].as_u64().map(|n| n as usize);
                let do_shuffle = index.is_none() || args["shuffle"].as_bool() == Some(true);
                let played = self
                    .begin_batch(
                        tracks,
                        do_shuffle,
                        args["queue"].as_bool() == Some(true),
                        index,
                        true,
                        false,
                        None,
                        true,
                    )
                    .await?;
                self.ok_reply(json!(played), None)
            }
            "play_album" => {
                let raw_id = args["id"].as_str().unwrap_or("").trim();
                if raw_id.is_empty() {
                    return Err("Не указан id альбома".into());
                }
                let cid = if raw_id.starts_with("album:") { raw_id.to_string() } else { format!("album:{raw_id}") };
                let (title, tracks) = self.tidal.fetch_collection_tracks(&cid).await?;
                let played = self
                    .begin_batch(
                        tracks,
                        args["shuffle"].as_bool() == Some(true),
                        args["queue"].as_bool() == Some(true),
                        args["index"].as_u64().map(|n| n as usize),
                        true,
                        false,
                        None,
                        false,
                    )
                    .await?;
                let mut v = json!(played);
                v["track"] = json!(played);
                v["playlist"] = json!(title);
                self.ok_reply(v, None)
            }
            "play_playlist" => {
                let cid = args["id"].as_str().unwrap_or("").trim();
                let q = args["query"].as_str().unwrap_or("").trim();
                let mut shuffle = args["shuffle"].as_bool() == Some(true);
                let queue_only = args["queue"].as_bool() == Some(true);
                let index = args["index"].as_u64().map(|n| n as usize);

                if !cid.is_empty() {
                    let is_liked = cid == "liked";
                    let (title, tracks) = self.tidal.fetch_collection_tracks(cid).await?;
                    if is_liked {
                        let mut st = self.state.lock().unwrap();
                        st.set_liked_ids(tracks.iter().map(|t| t.id.clone()));
                        if index.is_none() {
                            shuffle = true;
                        }
                    }
                    let played = self
                        .begin_batch(tracks, shuffle, queue_only, index, true, cid.starts_with("mix:"), None, is_liked)
                        .await?;
                    let mut v = json!(played);
                    v["track"] = json!(played);
                    v["playlist"] = json!(title);
                    return self.ok_reply(v, None);
                }

                if q.is_empty() {
                    return Err("Не указано название плейлиста".into());
                }
                let (q_clean, q_shuf) = resolver::extract_shuffle(q);
                if q_shuf {
                    shuffle = true;
                }
                if resolver::is_liked_query(&q_clean) {
                    let tracks = self.tidal.get_all_favorite_tracks(false).await?;
                    if tracks.is_empty() {
                        return Err("В избранном Tidal нет треков".into());
                    }
                    {
                        let mut st = self.state.lock().unwrap();
                        st.set_liked_ids(tracks.iter().map(|t| t.id.clone()));
                    }
                    let do_shuffle = index.is_none() || shuffle;
                    let played = self
                        .begin_batch(tracks, do_shuffle, queue_only, index, true, false, None, true)
                        .await?;
                    let mut v = json!(played);
                    v["track"] = json!(played);
                    v["playlist"] = json!("Мне нравится");
                    return self.ok_reply(v, None);
                }
                let res = resolver::resolve_collection(
                    &self.tidal,
                    if q_clean.is_empty() { q } else { &q_clean },
                    "playlist",
                    false,
                    58.0,
                    false,
                    false,
                )
                .await?
                .ok_or_else(|| format!("Плейлист «{q}» не найден в Tidal"))?;

                if res.is_liked {
                    let mut st = self.state.lock().unwrap();
                    st.set_liked_ids(res.tracks.iter().map(|t| t.id.clone()));
                    if index.is_none() {
                        shuffle = true;
                    }
                }
                let played = self
                    .begin_batch(res.tracks, shuffle, queue_only, index, true, res.is_mix, None, res.is_liked)
                    .await?;
                let mut v = json!(played);
                v["track"] = json!(played);
                v["playlist"] = json!(res.title);
                self.ok_reply(v, None)
            }
            "enqueue" => {
                let id = args["id"].as_str().unwrap_or("").trim();
                let q = args["query"].as_str().unwrap_or("").trim();
                let tr = if !id.is_empty() {
                    self.tidal.get_track(id).await?
                } else {
                    let (sq, _) = resolver::strip_song_keyword(q);
                    let tracks = resolver::search_tracks_smart(&self.tidal, &resolver::clean_song_query(&sq), 5).await?;
                    tracks
                        .into_iter()
                        .next()
                        .ok_or_else(|| format!("Не нашёл «{q}» в Tidal"))?
                };
                let active = self.state.lock().unwrap().is_active();
                if active {
                    self.state.lock().unwrap().queue.push_back(tr.clone());
                } else {
                    self.state.lock().unwrap().consecutive_errors = 0;
                    self.start_track(tr.clone(), 0.0).await;
                }
                self.ok_reply(json!(tr), None)
            }
            "pause" => {
                let (phase, pos, playing) = {
                    let st = self.state.lock().unwrap();
                    (st.phase, st.pos, st.is_playing())
                };
                eprintln!("tidal: op=pause phase={phase:?} pos={pos:.1}");
                if playing {
                    self.halt(true).await;
                }
                let st = self.state.lock().unwrap().remote_state(Some(true));
                let _ = self.state_tx.send(Some(st.clone()));
                Ok(json!({ "state": st, "value": st }))
            }
            "resume" => {
                let (phase, track_id, pos, resume_tr) = {
                    let mut st = self.state.lock().unwrap();
                    let resume_tr = if matches!(st.phase, Phase::Paused | Phase::Idle) && !st.track.id.is_empty() {
                        st.consecutive_errors = 0;
                        st.track_retries = 0;
                        Some((st.track.clone(), st.pos))
                    } else {
                        None
                    };
                    (st.phase, st.track.id.clone(), st.pos, resume_tr)
                };
                eprintln!("tidal: op=resume phase={phase:?} track={track_id} pos={pos:.1}");
                if let Some((tr, pos)) = resume_tr {
                    let played = self.start_track(tr, pos).await;
                    return self.ok_reply(json!(played), None);
                }
                let st = self.state.lock().unwrap().remote_state(None);
                Ok(json!({ "state": st, "value": st }))
            }
            "resume_saved" => {
                let saved = {
                    let mut st = self.state.lock().unwrap();
                    st.consecutive_errors = 0;
                    if !st.track.id.is_empty() {
                        Some((st.track.clone(), st.pos))
                    } else {
                        st.history.first().map(|h| (h.clone(), 0.0))
                    }
                };
                if let Some((tr, pos)) = saved {
                    let played = self.start_track(tr, pos).await;
                    return self.ok_reply(json!(played), None);
                }
                let (tr, _) = self.start_autoplay().await?;
                self.ok_reply(json!(tr), None)
            }
            "stop" => {
                self.halt(false).await;
                let st = self.state.lock().unwrap().remote_state(Some(true));
                Ok(json!({ "state": st, "value": st }))
            }
            "next" | "related" => {
                if let Some(tr) = self.advance_next(true).await? {
                    self.ok_reply(json!(format!("Включил «{}».", tr.title)), None)
                } else {
                    self.ok_reply(json!("Остановлено."), Some(true))
                }
            }
            "prev" => {
                let prev = {
                    let mut st = self.state.lock().unwrap();
                    st.consecutive_errors = 0;
                    if let Some(p) = st.prev_stack.pop() {
                        Some(p)
                    } else if st.is_active() && !st.track.id.is_empty() {
                        Some(st.track.clone())
                    } else {
                        None
                    }
                };
                let tr = prev.ok_or("Нет предыдущего трека")?;
                let played = self.start_track(tr, 0.0).await;
                self.ok_reply(json!(played), None)
            }
            "seek" => {
                let delta = args["delta"].as_f64().unwrap_or(0.0);
                let abs = args["abs"].as_bool() == Some(true);
                let (tr, target) = {
                    let mut st = self.state.lock().unwrap();
                    if !st.is_active() || st.track.id.is_empty() {
                        return Err("Сейчас ничего не играет".into());
                    }
                    st.consecutive_errors = 0;
                    st.track_retries = 0;
                    let dur = if st.dur > 0.0 { st.dur } else { st.track.duration };
                    let mut t = if abs { delta } else { st.pos + delta };
                    if t < 0.0 {
                        t = 0.0;
                    }
                    if dur > 1.0 && t > dur - 1.0 {
                        t = dur - 1.0;
                    }
                    (st.track.clone(), t)
                };
                let played = self.start_track(tr, target).await;
                self.ok_reply(json!(played), None)
            }
            "like" => {
                let id = {
                    let st = self.state.lock().unwrap();
                    args["id"]
                        .as_str()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .unwrap_or_else(|| st.track.id.clone())
                };
                if id.is_empty() {
                    return Err("Нет активного трека".into());
                }
                let loaded = self.ensure_liked_ids().await;
                let (already, name) = {
                    let st = self.state.lock().unwrap();
                    let name = if st.track.id == id && !st.track.title.is_empty() {
                        format!("«{}»", st.track.title)
                    } else {
                        "этот трек".to_string()
                    };
                    (st.liked_ids.contains(&id), name)
                };
                let want = args["liked"].as_bool().unwrap_or(!already);
                if want && already {
                    eprintln!("tidal: like skipped, track={id} already liked");
                    return Err(format!("лайк уже стоит — {name} уже в «Мне нравится»"));
                }
                if !want && !already && loaded {
                    eprintln!("tidal: unlike skipped, track={id} not liked");
                    return Err(format!("лайка нет — {name} не в «Мне нравится»"));
                }
                self.tidal.like_track(&id, want).await?;
                {
                    let mut st = self.state.lock().unwrap();
                    if want {
                        st.liked_ids.insert(id.clone());
                    } else {
                        st.liked_ids.remove(&id);
                    }
                }
                self.ok_reply(json!({ "id": id, "liked": want }), None)
            }
            "dislike" => {
                let (id, was_playing, is_cur) = {
                    let st = self.state.lock().unwrap();
                    let id = args["id"]
                        .as_str()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .unwrap_or_else(|| st.track.id.clone());
                    if id.is_empty() {
                        return Err("Нет активного трека".into());
                    }
                    (id.clone(), st.is_playing(), id == st.track.id)
                };
                let _ = self.tidal.like_track(&id, false).await;
                {
                    let mut st = self.state.lock().unwrap();
                    st.liked_ids.remove(&id);
                    st.queue.retain(|t| t.id != id);
                    st.played.retain(|t| t.id != id);
                }
                let next_tr = if is_cur && was_playing {
                    self.advance_next(true).await.ok().flatten()
                } else {
                    None
                };
                self.ok_reply(json!({ "id": id, "disliked": true, "next": next_tr }), None)
            }
            "radio" => {
                let (on, fetch_id): (bool, Option<String>) = {
                    let mut st = self.state.lock().unwrap();
                    let on = args["on"].as_bool().unwrap_or(!st.radio);
                    st.radio = on;
                    let fid = if on && st.is_active() && st.related.is_empty() {
                        Some(st.track.id.clone())
                    } else {
                        None
                    };
                    (on, fid)
                };
                if let Some(tid) = fetch_id {
                    self.fetch_radio_for(&tid).await;
                }
                self.ok_reply(json!(on), None)
            }
            "repeat" => {
                let is_rep = {
                    let mut st = self.state.lock().unwrap();
                    if let Some(mode) = args["mode"].as_str() {
                        st.is_repeat = mode == "one";
                        st.repeat_all = mode == "all";
                    } else {
                        st.is_repeat = args["on"].as_bool().unwrap_or(!st.is_repeat);
                        st.repeat_all = false;
                    }
                    if !st.playlist && !st.repeat_all {
                        st.played.clear();
                    }
                    st.is_repeat
                };
                self.ok_reply(json!(is_rep), None)
            }
            "search" => {
                let q = args["query"].as_str().unwrap_or("").trim();
                if q.is_empty() {
                    return self.ok_reply(json!({ "items": [] }), None);
                }
                let kind = args["type"].as_str().unwrap_or("track").trim().to_lowercase();
                let items: Vec<Value> = match kind.as_str() {
                    "" | "track" | "tracks" | "video" => {
                        resolver::search_tracks_smart(&self.tidal, q, 20)
                            .await?
                            .into_iter()
                            .map(|t| json!(t))
                            .collect()
                    }
                    "album" => self
                        .tidal
                        .search_raw(q, "ALBUMS", 20)
                        .await?
                        .albums
                        .into_iter()
                        .map(|a| json!(a))
                        .collect(),
                    "playlist" => self
                        .tidal
                        .search_raw(q, "PLAYLISTS", 20)
                        .await?
                        .playlists
                        .into_iter()
                        .map(|p| json!(p))
                        .collect(),
                    "artist" => self
                        .tidal
                        .search_raw(q, "ARTISTS", 20)
                        .await?
                        .artists
                        .into_iter()
                        .map(|a| json!(a))
                        .collect(),
                    _ => {
                        let r = self.tidal.search_raw(q, "TRACKS,ALBUMS,PLAYLISTS,ARTISTS", 20).await?;
                        let mut out = Vec::new();
                        out.extend(r.tracks.into_iter().take(8).map(|t| json!(t)));
                        out.extend(r.albums.into_iter().take(6).map(|a| json!(a)));
                        out.extend(r.playlists.into_iter().take(6).map(|p| json!(p)));
                        out.extend(r.artists.into_iter().take(4).map(|a| json!(a)));
                        out
                    }
                };
                self.ok_reply(json!({ "items": items }), None)
            }
            "library" => {
                let refresh = args["refresh"].as_bool() == Some(true);
                let lib = self.tidal.get_library(refresh).await?;
                {
                    let mut st = self.state.lock().unwrap();
                    if !lib.liked_ids.is_empty() {
                        st.set_liked_ids(lib.liked_ids.iter().cloned());
                    }
                }
                self.ok_reply(
                    json!({
                        "liked": lib.liked_count > 0,
                        "liked_count": lib.liked_count,
                        "playlists": lib.playlists,
                        "items": lib.playlists,
                        "albums": lib.albums,
                        "artists": lib.artists,
                    }),
                    None,
                )
            }
            "playlist_tracks" | "playlist_items" => {
                let id = args["id"].as_str().unwrap_or("").trim();
                let refresh = args["refresh"].as_bool() == Some(true);
                let (title, tracks) = self.tidal.fetch_collection_tracks_with_refresh(id, refresh).await?;
                self.ok_reply(json!({ "items": tracks, "tracks": tracks, "title": title }), None)
            }
            "queue_move" | "queue_remove" | "unqueue" | "queue_play" => {
                let idx = args["index"].as_u64().ok_or("Неверная позиция")? as usize;
                let expected = args["expected"].as_str().unwrap_or("");
                if op == "queue_play" {
                    let tr = {
                        let mut st = self.state.lock().unwrap();
                        let qlen = st.queue.len();
                        let tr = if idx < qlen {
                            let t = st.queue.get(idx).cloned().ok_or("Очередь уже изменилась")?;
                            if !expected.is_empty() && expected != t.id {
                                return Err("Очередь уже изменилась".into());
                            }
                            st.queue.remove(idx).unwrap()
                        } else if st.radio || st.wave_mode {
                            let ridx = idx - qlen;
                            let t = st.related.get(ridx).cloned().ok_or("Очередь уже изменилась")?;
                            if !expected.is_empty() && expected != t.id {
                                return Err("Очередь уже изменилась".into());
                            }
                            st.related.remove(ridx).unwrap()
                        } else {
                            return Err("Очередь уже изменилась".into());
                        };
                        if (st.playlist || st.repeat_all) && !st.track.id.is_empty() {
                            let prev = st.track.clone();
                            st.played.push(prev);
                        }
                        tr
                    };
                    let played = self.start_track(tr, 0.0).await;
                    return self.ok_reply(json!(played), None);
                }

                let snap = {
                    let mut st = self.state.lock().unwrap();
                    let qlen = st.queue.len();
                    let tr = if idx < qlen {
                        let t = st.queue.get(idx).cloned().ok_or("Очередь уже изменилась")?;
                        if !expected.is_empty() && expected != t.id {
                            return Err("Очередь уже изменилась".into());
                        }
                        st.queue.remove(idx).unwrap()
                    } else if st.radio || st.wave_mode {
                        let ridx = idx - qlen;
                        let t = st.related.get(ridx).cloned().ok_or("Очередь уже изменилась")?;
                        if !expected.is_empty() && expected != t.id {
                            return Err("Очередь уже изменилась".into());
                        }
                        st.related.remove(ridx).unwrap()
                    } else {
                        return Err("Очередь уже изменилась".into());
                    };
                    if op == "queue_move" {
                        let to = args["to"].as_u64().ok_or("Неверная позиция")? as usize;
                        while st.queue.len() < to && !st.related.is_empty() {
                            if let Some(r) = st.related.pop_front() {
                                st.queue.push_back(r);
                            }
                        }
                        let insert_at = to.min(st.queue.len());
                        st.queue.insert(insert_at, tr);
                    }
                    st.snapshot()
                };
                self.ok_reply(snap, None)
            }
            "queue_clear" => {
                let snap = {
                    let mut st = self.state.lock().unwrap();
                    st.queue.clear();
                    st.related.clear();
                    st.snapshot()
                };
                self.ok_reply(snap, None)
            }
            "account" => {
                let sess = self.tidal.session();
                if sess.is_logged_in() {
                    self.ok_reply(
                        json!({
                            "signed_in": true,
                            "login": sess.username,
                            "display_name": sess.username,
                        }),
                        None,
                    )
                } else {
                    self.ok_reply(json!({ "signed_in": false }), None)
                }
            }
            "propose" => Err("Не поддерживается".into()),
            other => Err(format!("Операция не поддерживается: {other}")),
        }
    }

    async fn handle_panel_action(self: &Arc<Self>, params: Value) -> Result<Value, String> {
        let act = params["action"].as_str().unwrap_or("").trim();
        match act {
            "login" => {
                let start = self.tidal.start_oauth().await?;
                Ok(json!({
                    "message": format!(
                        "Откройте {} (код: {}) в течение {} мин и подтвердите вход. Затем нажмите «Проверить вход».",
                        start.verification_uri,
                        start.user_code,
                        (start.expires_in / 60).max(1)
                    )
                }))
            }
            "check" => {
                let sess = self.tidal.session();
                if !sess.is_logged_in() {
                    return Ok(json!({
                        "message": "Вход в Tidal ещё не выполнен. Нажмите «Войти в Tidal (OAuth)»."
                    }));
                }
                match self.tidal.get_library(true).await {
                    Ok(lib) => Ok(json!({
                        "message": format!(
                            "Tidal подключён: {} ({}). Избранных треков: {}, плейлистов/миксов: {}, альбомов: {}.",
                            sess.username,
                            sess.country_code,
                            lib.liked_count,
                            lib.playlists.len(),
                            lib.albums.len()
                        )
                    })),
                    Err(e) => Ok(json!({
                        "message": format!("Сессия сохранена ({}), но проверка сети не удалась: {e}", sess.username)
                    })),
                }
            }
            "autoplay" => {
                let (tr, title) = self.start_autoplay().await?;
                let who = if tr.author.is_empty() { String::new() } else { format!("{} — ", tr.author) };
                Ok(json!({ "message": format!("Включил «{title}»: {who}{}", tr.title) }))
            }
            "logout" => {
                self.halt(false).await;
                self.tidal.logout();
                Ok(json!({ "message": "Выход из Tidal выполнен, токен удалён с колонки." }))
            }
            other => Ok(json!({ "message": format!("Неизвестное действие: {other}") })),
        }
    }

    async fn handle_tool(self: &Arc<Self>, params: Value) -> Result<Value, String> {
        let name = params["name"].as_str().unwrap_or("");
        match name {
            "tidal_list_playlists" => {
                let lib = self.tidal.get_library(false).await?;
                let mut pls = Vec::new();
                let mut mixes = Vec::new();
                let mut albs = Vec::new();
                for p in &lib.playlists {
                    if p.id == "liked" {
                        pls.push(format!("Мне нравится ({})", p.count));
                    } else if p.id.starts_with("mix:") {
                        mixes.push(p.title.clone());
                    } else if !p.title.is_empty() {
                        pls.push(p.title.clone());
                    }
                }
                for a in &lib.albums {
                    if !a.title.is_empty() {
                        albs.push(a.title.clone());
                    }
                }
                let mut parts = Vec::new();
                if !pls.is_empty() {
                    parts.push(format!("Плейлисты: {}", pls.join(", ")));
                }
                if !mixes.is_empty() {
                    parts.push(format!("Миксы: {}", mixes.join(", ")));
                }
                if !albs.is_empty() {
                    parts.push(format!("Альбомы: {}", albs.join(", ")));
                }
                if parts.is_empty() {
                    return Ok(json!("Библиотека Tidal пуста."));
                }
                Ok(json!(format!(
                    "{}. Основной плейлист пользователя («мой плейлист» / «мои песни» / «любимые») — «Мне нравится», его включай через play_music с query «мне нравится». Чтобы включить другой плейлист или микс, вызови play_music с query «плейлист <точное название>».",
                    parts.join(". ")
                )))
            }
            "tidal_shuffle" => Ok(json!(self.shuffle_active_queue().await)),
            other => Err(format!("Неизвестный инструмент: {other}")),
        }
    }
}

fn shuffle_avoiding_recent(tracks: &mut [Track], avoid_ids: &HashSet<String>) {
    let mut rng = rand::thread_rng();
    tracks.shuffle(&mut rng);
    if tracks.len() > 1 && avoid_ids.contains(&tracks[0].id) {
        if let Some(pos) = tracks.iter().position(|t| !avoid_ids.contains(&t.id)) {
            tracks.swap(0, pos);
        }
    }
}

fn apply_settings(st: &mut PlayerState, settings: &Map<String, Value>) {
    if let Some(q) = settings.get("quality").and_then(Value::as_str) {
        let u = q.trim().to_uppercase();
        if matches!(u.as_str(), "LOSSLESS" | "HIGH" | "LOW") {
            st.quality = u;
        }
    }
    if let Some(p) = settings.get("proxy_url").and_then(Value::as_str) {
        st.proxy_url = p.trim().to_string();
    }
}

struct Wrapper(Arc<TidalPlugin>);

impl Plugin for Wrapper {
    fn tools(&self) -> Vec<Value> {
        // Flat format (NO nested "function" key!) per YaJarvis contract
        vec![
            json!({
                "type": "function",
                "name": "tidal_list_playlists",
                "description": "Возвращает список личных плейлистов, персональных миксов (My Daily Discovery, My Mix 1–8) и сохранённых альбомов пользователя в Tidal. Основной личный плейлист («мой плейлист», «мои песни», «мои треки», «любимые») — это «Мне нравится» (включай через play_music с query «мне нравится»). Вызывай, когда пользователь спрашивает какие у него есть плейлисты или миксы, либо нужно уточнить точное название перед вызовом play_music с query «плейлист <название>».",
                "parameters": {
                    "type": "object",
                    "properties": {}
                }
            }),
            json!({
                "type": "function",
                "name": "tidal_shuffle",
                "description": "Перемешивает текущую очередь воспроизведения в Tidal (случайное воспроизведение / шаффл / вперемешку), пока играет музыка. Вызывай вместо music_control, когда пользователь просит включить случайное воспроизведение или перемешать треки.",
                "parameters": {
                    "type": "object",
                    "properties": {}
                }
            }),
        ]
    }

    fn configure(&self, settings: Map<String, Value>) {
        let proxy = {
            let mut st = self.0.state.lock().unwrap();
            apply_settings(&mut st, &settings);
            st.proxy_url.clone()
        };
        if let Err(e) = self.0.tidal.set_proxy(proxy) {
            eprintln!("tidal configure proxy err: {e}");
        }
    }

    fn stop(&self) {
        self.0.halt_sync();
    }

    fn request(&self, method: &str, params: Value) -> Response<'_> {
        let method = method.to_owned();
        let plugin = self.0.clone();
        Box::pin(async move {
            match method.as_str() {
                "music" => plugin.handle_music(params).await,
                "volume" => {
                    if let Some(v) = params.get("v").and_then(Value::as_f64) {
                        plugin.audio.set_gain(v as f32);
                    }
                    Ok(Value::Null)
                }
                "event" => {
                    if let Some(ev) = params.get("type").and_then(Value::as_str) {
                        plugin.audio.on_dialog_event(ev);
                    }
                    Ok(Value::Null)
                }
                "tool" => plugin.handle_tool(params).await,
                "panel.action" => plugin.handle_panel_action(params).await,
                "command" => {
                    let text = params.as_str().unwrap_or("");
                    let n = resolver::norm_text(text);
                    if matches!(
                        n.as_str(),
                        "перемешай"
                            | "перемешай очередь"
                            | "перемешай музыку"
                            | "включи случайное воспроизведение"
                            | "случайное воспроизведение"
                            | "включи шаффл"
                            | "шаффл"
                    ) {
                        return Ok(json!(plugin.shuffle_active_queue().await));
                    }
                    Ok(Value::Null)
                }
                "uninstall" => {
                    plugin.halt(false).await;
                    plugin.tidal.logout();
                    Ok(Value::Null)
                }
                _ => Ok(Value::Null),
            }
        })
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> std::io::Result<()> {
    process::serve_rpc(|init, host| {
        let plugin = TidalPlugin::new(&init.settings, host)?;
        Ok(Box::new(Wrapper(plugin)))
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shuffle_avoiding_recent_keeps_all_tracks_and_avoids_head_repeat() {
        let make = |id: &str| Track {
            id: id.into(),
            title: id.into(),
            ..Track::empty()
        };
        let mut avoid = HashSet::new();
        avoid.insert("t0".into());
        avoid.insert("t1".into());
        avoid.insert("t2".into());

        for _ in 0..40 {
            let mut list: Vec<Track> = (0..10).map(|i| make(&format!("t{i}"))).collect();
            shuffle_avoiding_recent(&mut list, &avoid);
            assert_eq!(list.len(), 10);
            assert!(!avoid.contains(&list[0].id), "unexpected recent head: {}", list[0].id);
            let uniq: HashSet<String> = list.iter().map(|t| t.id.clone()).collect();
            assert_eq!(uniq.len(), 10);
        }
    }
}
