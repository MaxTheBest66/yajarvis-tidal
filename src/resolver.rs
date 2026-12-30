use crate::tidal::{CollectionItem, TidalClient, Track};
use std::collections::HashSet;

pub fn norm_text(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut prev_space = true;
    for ch in s.chars() {
        for lc in ch.to_lowercase() {
            let c = if lc == 'ё' { 'е' } else { lc };
            if c.is_alphanumeric() {
                out.push(c);
                prev_space = false;
            } else if !prev_space {
                out.push(' ');
                prev_space = true;
            }
        }
    }
    out.trim().to_string()
}

pub fn has_cyrillic(s: &str) -> bool {
    s.chars().any(|c| ('\u{0400}'..='\u{04FF}').contains(&c))
}

pub fn translit(s: &str) -> String {
    let mut out = String::with_capacity(s.len() * 2);
    for ch in norm_text(s).chars() {
        match ch {
            'а' => out.push('a'),
            'б' => out.push('b'),
            'в' => out.push('v'),
            'г' => out.push('g'),
            'д' => out.push('d'),
            'е' | 'ё' | 'э' => out.push('e'),
            'ж' => out.push_str("zh"),
            'з' => out.push('z'),
            'и' => out.push('i'),
            'й' | 'ы' => out.push('y'),
            'к' => out.push('k'),
            'л' => out.push('l'),
            'м' => out.push('m'),
            'н' => out.push('n'),
            'о' => out.push('o'),
            'п' => out.push('p'),
            'р' => out.push('r'),
            'с' => out.push('s'),
            'т' => out.push('t'),
            'у' => out.push('u'),
            'ф' => out.push('f'),
            'х' => out.push_str("kh"),
            'ц' => out.push_str("ts"),
            'ч' => out.push_str("ch"),
            'ш' => out.push_str("sh"),
            'щ' => out.push_str("shch"),
            'ю' => out.push_str("yu"),
            'я' => out.push_str("ya"),
            'ъ' | 'ь' => {}
            other => out.push(other),
        }
    }
    out
}

pub fn phonetic(s: &str) -> String {
    let mut words: Vec<String> = translit(s)
        .split_whitespace()
        .map(|w| match w {
            "may" | "maj" | "my" => "mi".to_string(),
            "tu" | "to" => "to".to_string(),
            other => other.to_string(),
        })
        .collect();
    let mut t = words.drain(..).collect::<Vec<_>>().join(" ");
    for (from, to) in [
        ("dzh", "j"),
        ("zh", "j"),
        ("jh", "j"),
        ("joh", "jo"),
        ("ph", "f"),
        ("ck", "k"),
        ("qu", "k"),
        ("c", "k"),
        ("w", "v"),
        ("kh", "h"),
        ("y", "i"),
        ("ee", "i"),
        ("oo", "u"),
    ] {
        t = t.replace(from, to);
    }
    let mut collapsed = String::with_capacity(t.len());
    let mut prev: Option<char> = None;
    for ch in t.chars() {
        if prev != Some(ch) {
            collapsed.push(ch);
            prev = Some(ch);
        }
    }
    collapsed
}

/// Similarity ratio 0.0..=1.0 using LCS length (behaves very similarly to difflib.SequenceMatcher).
pub fn seq_ratio(a: &str, b: &str) -> f64 {
    let av: Vec<char> = a.chars().collect();
    let bv: Vec<char> = b.chars().collect();
    let (m, n) = (av.len(), bv.len());
    if m == 0 || n == 0 {
        return 0.0;
    }
    let mut prev = vec![0usize; n + 1];
    let mut curr = vec![0usize; n + 1];
    for i in 1..=m {
        for j in 1..=n {
            curr[j] = if av[i - 1] == bv[j - 1] {
                prev[j - 1] + 1
            } else {
                prev[j].max(curr[j - 1])
            };
        }
        std::mem::swap(&mut prev, &mut curr);
    }
    (2.0 * prev[n] as f64) / (m + n) as f64
}

fn ru_num(w: &str) -> &str {
    match w {
        "один" | "первый" | "первого" | "раз" => "1",
        "два" | "второй" | "второго" => "2",
        "три" | "третий" | "третьего" => "3",
        "четыре" | "четвертый" => "4",
        "пять" | "пятый" => "5",
        "шесть" | "шестой" => "6",
        "семь" | "седьмой" => "7",
        "восемь" | "восьмой" => "8",
        other => other,
    }
}

pub fn clean_collection_query(raw: &str) -> String {
    const NOISE: &[&str] = &[
        "плейлист", "плейлиста", "плейлисты", "альбом", "альбома", "альбомы", "album",
        "группа", "группу", "группы", "исполнитель", "исполнителя", "артист", "артиста",
        "tidal", "тидал", "тидале", "тайдал", "тайдале", "idol",
        "вперемешку", "перемешай", "перемешать", "случайно", "шаффл", "shuffle",
        "включи", "поставь", "запусти",
    ];
    let n = norm_text(raw);
    let kept: Vec<&str> = n
        .split_whitespace()
        .map(ru_num)
        .filter(|w| !NOISE.contains(w))
        .collect();
    kept.join(" ")
}

pub fn clean_artist_query(raw: &str) -> String {
    const NOISE: &[&str] = &[
        "группа", "группу", "группы", "исполнитель", "исполнителя", "артист", "артиста",
        "песни", "треки", "хиты", "популярные", "популярную", "популярных", "лучшие", "лучшее", "топ",
        "музыка", "музыку", "подборка", "подборку", "коллекция", "коллекцию",
        "tidal", "тидал", "тидале", "тайдал", "тайдале",
        "вперемешку", "перемешай", "перемешать", "случайно", "шаффл", "shuffle",
        "включи", "поставь", "запусти", "band", "artist", "top", "tracks", "songs", "hits", "best", "popular",
    ];
    let n = norm_text(raw);
    let kept: Vec<&str> = n.split_whitespace().filter(|w| !NOISE.contains(w)).collect();
    let res = kept.join(" ");
    if res.is_empty() { n } else { res }
}

pub fn score_title(query_clean: &str, title: &str) -> f64 {
    let q = norm_text(query_clean);
    let t = norm_text(title);
    if q.is_empty() || t.is_empty() {
        return 0.0;
    }
    if q == t {
        return 100.0;
    }
    let qt = translit(&q);
    let tt = translit(&t);
    if qt == tt {
        return 95.0;
    }
    let qp = phonetic(&q);
    let tp = phonetic(&t);
    if qp == tp && qp.len() >= 3 {
        return 93.0;
    }
    if q.contains(&t) || t.contains(&q) {
        return 85.0;
    }
    if qt.contains(&tt) || tt.contains(&qt) {
        return 80.0;
    }
    if qp.len() >= 4 && (qp.contains(&tp) || tp.contains(&qp)) {
        return 78.0;
    }
    // Personal Tidal mix aliases
    if (qt.contains("discovery")
        || qt.contains("diskaveri")
        || q.contains("открыт")
        || q.contains("ежедневн")
        || q.contains("микс дня")
        || q.contains("дейли")
        || qt.contains("daily"))
        && tt.contains("daily discovery")
    {
        return 98.0;
    }
    let mix_num = q
        .split_whitespace()
        .find(|w| w.len() == 1 && matches!(w.as_bytes()[0], b'1'..=b'8'));
    if (qt.contains("mix") || qt.contains("miks") || q.contains("микс")) && tt.contains("my mix") {
        if let Some(num) = mix_num {
            return if tt == format!("my mix {num}") { 99.0 } else { 0.0 };
        }
        if tt == "my mix 1" {
            return 90.0;
        }
    }

    let qw: HashSet<&str> = qt.split_whitespace().collect();
    let tw: HashSet<&str> = tt.split_whitespace().collect();
    let overlap = qw.intersection(&tw).count() as f64 / qw.len().max(1) as f64;
    let qpw: HashSet<&str> = qp.split_whitespace().collect();
    let tpw: HashSet<&str> = tp.split_whitespace().collect();
    let p_overlap = qpw.intersection(&tpw).count() as f64 / qpw.len().max(1) as f64;
    let ratio = seq_ratio(&qt, &tt).max(seq_ratio(&qp, &tp));
    (overlap * 75.0).max(p_overlap * 78.0).max(ratio * 82.0)
}

pub fn artist_exact_score(query_clean: &str, artist_name: &str) -> f64 {
    let q = norm_text(query_clean);
    let a = norm_text(artist_name);
    if q.is_empty() || a.is_empty() {
        return 0.0;
    }
    if q == a {
        return 100.0;
    }
    let qt = translit(&q);
    let at = translit(&a);
    if qt == at {
        return 97.0;
    }
    let qp = phonetic(&q);
    let ap = phonetic(&a);
    if qp == ap && qp.len() >= 3 {
        return 95.0;
    }
    let qt_nt = qt.strip_prefix("the ").unwrap_or(&qt);
    let at_nt = at.strip_prefix("the ").unwrap_or(&at);
    let qp_nt = qp.strip_prefix("the ").unwrap_or(&qp);
    let ap_nt = ap.strip_prefix("the ").unwrap_or(&ap);
    if qt_nt == at_nt && qt_nt.len() >= 3 {
        return 96.0;
    }
    if qp_nt == ap_nt && qp_nt.len() >= 3 {
        return 94.0;
    }
    if qt_nt.split_whitespace().count() != at_nt.split_whitespace().count() {
        return 0.0;
    }
    let ratio = seq_ratio(qt_nt, at_nt).max(seq_ratio(qp_nt, ap_nt));
    if ratio >= 0.81 {
        (ratio * 1000.0).round() / 10.0
    } else {
        0.0
    }
}

fn strip_parens(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut depth = 0usize;
    for ch in s.chars() {
        match ch {
            '(' => depth += 1,
            ')' => depth = depth.saturating_sub(1),
            c if depth == 0 => out.push(c),
            _ => {}
        }
    }
    out.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[derive(Clone, Debug)]
pub struct ResolvedCollection {
    pub title: String,
    pub is_mix: bool,
    pub is_liked: bool,
    pub tracks: Vec<Track>,
}

pub async fn resolve_collection(
    tidal: &TidalClient,
    q: &str,
    kind: &str, // any | playlist | mix | album | artist | liked
    library_only: bool,
    min_score: f64,
    strict_artist: bool,
    strict_album: bool,
) -> Result<Option<ResolvedCollection>, String> {
    let k = kind.to_lowercase();
    let qn = norm_text(q);
    let qclean = if k == "artist" {
        clean_artist_query(q)
    } else {
        clean_collection_query(q)
    };
    let q_use = if qclean.is_empty() { qn.as_str() } else { qclean.as_str() };

    if k == "liked" || (!matches!(k.as_str(), "artist" | "album") && is_liked_query(q)) {
        let tracks = tidal.get_all_favorite_tracks(false).await?;
        if tracks.is_empty() {
            return Ok(None);
        }
        return Ok(Some(ResolvedCollection {
            title: "Мне нравится".into(),
            is_mix: false,
            is_liked: true,
            tracks,
        }));
    }

    // 1. User's OWN library FIRST
    if let Ok(lib) = tidal.get_library(false).await {
        let mut cands: Vec<(f64, CollectionItem)> = Vec::new();

        if matches!(k.as_str(), "any" | "playlist" | "mix") {
            for item in &lib.playlists {
                if item.id == "liked" {
                    continue;
                }
                if k == "mix" && !item.id.starts_with("mix:") {
                    continue;
                }
                let sc = score_title(q_use, &item.title);
                if sc >= min_score {
                    cands.push((sc + if !item.generated { 3.0 } else { 0.0 }, item.clone()));
                }
            }
        }

        if matches!(k.as_str(), "any" | "album") {
            let alb_min = (if strict_album { 84.0_f64 } else { 62.0_f64 }).max(min_score);
            for item in &lib.albums {
                let cnt: usize = item.count.parse().unwrap_or(0);
                if strict_album && cnt < 3 {
                    continue;
                }
                let full = format!("{} {}", item.author, item.title);
                let sc = if strict_album {
                    artist_exact_score(q_use, &item.title).max(artist_exact_score(q_use, &full))
                } else {
                    score_title(q_use, &item.title).max(score_title(q_use, &full))
                };
                if sc >= alb_min {
                    cands.push((sc, item.clone()));
                }
            }
        }

        if matches!(k.as_str(), "any" | "artist") {
            let art_min = (if k == "artist" { 82.0_f64 } else { 84.0_f64 }).max(min_score);
            for item in &lib.artists {
                let sc = artist_exact_score(q_use, &item.title);
                if sc >= art_min {
                    cands.push((sc, item.clone()));
                }
            }
        }

        if !cands.is_empty() {
            cands.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap_or(std::cmp::Ordering::Equal));
            let (_, best) = &cands[0];
            if let Ok((title, tracks)) = tidal.fetch_collection_tracks(&best.id).await
                && !tracks.is_empty()
            {
                return Ok(Some(ResolvedCollection {
                    title: if title.is_empty() { best.title.clone() } else { title },
                    is_mix: best.id.starts_with("mix:"),
                    is_liked: false,
                    tracks,
                }));
            }
        }
    }

    if library_only {
        return Ok(None);
    }

    // 2. Tidal catalog search
    let mut search_terms = vec![q_use.to_string()];
    if has_cyrillic(q_use) {
        let tr = translit(q_use);
        if !tr.is_empty() && tr != q_use {
            search_terms.push(tr);
        }
    }

    match k.as_str() {
        "album" => {
            for term in &search_terms {
                let Ok(res) = tidal.search_raw(term, "ALBUMS,TRACKS", 5).await else { continue };
                if strict_album {
                    if let Some(th) = &res.top_hit {
                        if th.kind == "TRACKS" {
                            break;
                        }
                        if th.kind == "ALBUMS" {
                            let ntr = th.value["numberOfTracks"].as_u64().unwrap_or(0);
                            if ntr >= 3
                                && let Some(sa) = crate::tidal::parse_album(&th.value)
                            {
                                let clean_t = strip_parens(&sa.title);
                                let sc = score_title(q_use, &clean_t)
                                    .max(score_title(q_use, &format!("{} {}", sa.author, clean_t)));
                                if sc >= 72.0
                                    && let Ok((title, tracks)) = tidal.fetch_collection_tracks(&sa.id).await
                                    && !tracks.is_empty()
                                {
                                    return Ok(Some(ResolvedCollection {
                                        title: if title.is_empty() { sa.title } else { title },
                                        is_mix: false,
                                        is_liked: false,
                                        tracks,
                                    }));
                                }
                            }
                        }
                    }
                } else {
                    let mut ordered = Vec::new();
                    if let Some(th) = &res.top_hit
                        && th.kind == "ALBUMS"
                        && let Some(sa) = crate::tidal::parse_album(&th.value)
                    {
                        ordered.push(sa);
                    }
                    for a in res.albums {
                        if !ordered.iter().any(|x| x.id == a.id) {
                            ordered.push(a);
                        }
                    }
                    for sa in ordered {
                        if let Ok((title, tracks)) = tidal.fetch_collection_tracks(&sa.id).await
                            && !tracks.is_empty()
                        {
                            return Ok(Some(ResolvedCollection {
                                title: if title.is_empty() { sa.title } else { title },
                                is_mix: false,
                                is_liked: false,
                                tracks,
                            }));
                        }
                    }
                }
            }
        }
        "artist" => {
            for term in &search_terms {
                let Ok(res) = tidal.search_raw(term, "ARTISTS,TRACKS", 5).await else { continue };
                if strict_artist {
                    if let Some(th) = &res.top_hit {
                        if th.kind == "TRACKS" {
                            break;
                        }
                        if th.kind == "ARTISTS"
                            && let Some(sa) = crate::tidal::parse_artist(&th.value)
                        {
                            let sc = artist_exact_score(q_use, &sa.title);
                            if sc >= 81.0
                                && let Ok((title, tracks)) = tidal.fetch_collection_tracks(&sa.id).await
                                && !tracks.is_empty()
                            {
                                return Ok(Some(ResolvedCollection {
                                    title: if title.is_empty() { sa.title } else { title },
                                    is_mix: false,
                                    is_liked: false,
                                    tracks,
                                }));
                            }
                        }
                    }
                } else {
                    let mut ordered = Vec::new();
                    if let Some(th) = &res.top_hit
                        && th.kind == "ARTISTS"
                        && let Some(sa) = crate::tidal::parse_artist(&th.value)
                    {
                        ordered.push(sa);
                    }
                    for a in res.artists {
                        if !ordered.iter().any(|x| x.id == a.id) {
                            ordered.push(a);
                        }
                    }
                    for sa in ordered {
                        if let Ok((title, tracks)) = tidal.fetch_collection_tracks(&sa.id).await
                            && !tracks.is_empty()
                        {
                            return Ok(Some(ResolvedCollection {
                                title: if title.is_empty() { sa.title } else { title },
                                is_mix: false,
                                is_liked: false,
                                tracks,
                            }));
                        }
                    }
                }
            }
        }
        _ => {
            if let Ok(res) = tidal.search_raw(q_use, "PLAYLISTS", 5).await {
                for sp in res.playlists {
                    if let Ok((title, tracks)) = tidal.fetch_collection_tracks(&sp.id).await
                        && !tracks.is_empty()
                    {
                        return Ok(Some(ResolvedCollection {
                            title: if title.is_empty() { sp.title } else { title },
                            is_mix: false,
                            is_liked: false,
                            tracks,
                        }));
                    }
                }
            }
        }
    }

    Ok(None)
}

/// Smart track search with Cyrillic-artist fallback (e.g. "джерри хейл мяу" -> "Jerry Heil мяу" -> MEOW).
pub async fn search_tracks_smart(tidal: &TidalClient, q: &str, limit: usize) -> Result<Vec<Track>, String> {
    let mut tracks = tidal.search_raw(q, "TRACKS", limit).await?.tracks;
    if !tracks.is_empty() || !has_cyrillic(q) {
        return Ok(tracks);
    }

    let mut fallbacks: Vec<String> = Vec::new();
    if let Ok(probe) = tidal.search_raw(q, "ARTISTS,ALBUMS", 3).await {
        let cand_artist = probe
            .artists
            .first()
            .map(|a| a.title.clone())
            .or_else(|| probe.albums.first().map(|a| a.author.clone()))
            .unwrap_or_default();
        if !cand_artist.is_empty() && !has_cyrillic(&cand_artist) {
            let ar_pwords: Vec<String> = phonetic(&cand_artist)
                .split_whitespace()
                .map(str::to_string)
                .collect();
            let rest: Vec<String> = norm_text(q)
                .split_whitespace()
                .filter(|w| {
                    let wp = phonetic(w);
                    !ar_pwords.iter().any(|ap| seq_ratio(&wp, ap) >= 0.72)
                })
                .map(str::to_string)
                .collect();
            if !rest.is_empty() {
                fallbacks.push(format!("{cand_artist} {}", rest.join(" ")));
            }
        }
    }
    let tr = translit(q);
    if !tr.is_empty() && !fallbacks.contains(&tr) {
        fallbacks.push(tr);
    }
    for fq in fallbacks {
        if let Ok(res) = tidal.search_raw(&fq, "TRACKS", limit).await
            && !res.tracks.is_empty()
        {
            tracks = res.tracks;
            break;
        }
    }
    Ok(tracks)
}

pub fn remove_exact_phrases(s: &str, phrases: &[&str]) -> String {
    let mut work = format!(" {} ", s.trim());
    for p in phrases {
        let pat = format!(" {p} ");
        while work.contains(&pat) {
            work = work.replace(&pat, " ");
        }
    }
    work.split_whitespace().collect::<Vec<_>>().join(" ")
}

pub fn strip_leading_words(s: &str, words: &[&str]) -> String {
    let mut work = format!(" {} ", s.trim());
    loop {
        let mut changed = false;
        for w in words {
            let pat = format!(" {w} ");
            if work.starts_with(&pat) {
                work = format!(" {}", &work[pat.len()..]);
                changed = true;
                break;
            }
        }
        if !changed {
            break;
        }
    }
    work.trim().to_string()
}

pub fn extract_shuffle(q: &str) -> (String, bool) {
    const SHUF: &[&str] = &[
        "в случайном порядке",
        "вперемешку",
        "перемешай",
        "перемешать",
        "случайно",
        "шаффл",
        "shuffle",
    ];
    let n = norm_text(q);
    if !SHUF.iter().any(|w| n.contains(w)) {
        return (q.trim().to_string(), false);
    }
    (remove_exact_phrases(&n, SHUF), true)
}

pub fn is_wave_query(q: &str) -> bool {
    let n = norm_text(q);
    matches!(
        n.as_str(),
        "" | "моя волна"
            | "мою волну"
            | "волна"
            | "радио"
            | "музыка"
            | "музыку"
            | "что нибудь"
            | "что нибудь послушать"
            | "рекомендации"
            | "мои рекомендации"
            | "на свой вкус"
            | "tidal"
            | "тидал"
            | "тайдал"
    )
}

pub fn is_liked_query(q: &str) -> bool {
    let n = norm_text(q);
    if ["мне нравится", "любим", "избранн", "лайк", "liked"]
        .iter()
        .any(|w| n.contains(w))
    {
        return true;
    }
    let stripped = strip_leading_words(&n, &["включи", "поставь", "запусти", "сыграй", "играй"]);
    let stripped = strip_leading_words(&stripped, &["плейлист", "плейлиста"]);
    let stripped = remove_exact_phrases(
        &stripped,
        &[
            "в случайном порядке",
            "вперемешку",
            "перемешай",
            "перемешать",
            "случайно",
            "шаффл",
            "shuffle",
            "в тидале",
            "на тидале",
            "из тидала",
            "через тидал",
            "в тидал",
            "на тидал",
            "в тайдале",
            "на тайдале",
            "из тайдала",
            "через тайдал",
            "в тайдал",
            "на тайдал",
            "в tidal",
            "на tidal",
            "из tidal",
            "через tidal",
            "tidal",
            "тидал",
            "тайдал",
        ],
    );
    matches!(
        stripped.as_str(),
        "мой плейлист"
            | "моего плейлиста"
            | "свой плейлист"
            | "мой плэйлист"
            | "мои песни"
            | "мои треки"
            | "моя музыка"
            | "мою музыку"
            | "моих песен"
            | "моих треков"
            | "мой список"
            | "плейлист мой"
            | "my playlist"
            | "my tracks"
            | "my songs"
            | "my favorites"
            | "my favourites"
    )
}

pub fn strip_song_keyword(q: &str) -> (String, bool) {
    let n = strip_leading_words(&norm_text(q), &["включи", "поставь", "запусти", "сыграй", "играй"]);
    const PREFIXES: &[&str] = &[
        "найди песню ",
        "найди трек ",
        "найти песню ",
        "найти трек ",
        "поиск песни ",
        "поиск трека ",
        "поиск ",
        "песня ",
        "песню ",
        "трек ",
        "композиция ",
        "композицию ",
        "song ",
        "track ",
    ];
    for p in PREFIXES {
        if let Some(rest) = n.strip_prefix(p) {
            return (rest.trim().to_string(), true);
        }
    }
    (q.trim().to_string(), false)
}

pub fn clean_song_query(raw: &str) -> String {
    let q = raw.trim();
    if q.is_empty() {
        return String::new();
    }
    let n = norm_text(q);
    let mut stripped = remove_exact_phrases(
        &n,
        &[
            "в тидале", "на тидале", "из тидала", "через тидал", "в тидал", "на тидал",
            "в тайдале", "на тайдале", "из тайдала", "через тайдал", "в тайдал", "на тайдал",
            "в tidal", "на tidal", "из tidal", "через tidal",
        ],
    );
    stripped = strip_leading_words(
        &stripped,
        &[
            "tidal", "тидал", "тайдал",
            "группа", "группу", "группы", "исполнитель", "исполнителя", "артист", "артиста",
        ],
    );
    if !stripped.is_empty() && stripped != n {
        stripped
    } else {
        q.to_string()
    }
}

pub fn detect_collection_intent(q: &str) -> Option<(&'static str, String)> {
    let n = norm_text(q);
    let padded = format!(" {n} ");
    // Explicit album ANYWHERE in query
    if [" альбом ", " альбома ", " альбомы ", " album "]
        .iter()
        .any(|w| padded.contains(w))
    {
        let cleaned = remove_exact_phrases(
            &n,
            &[
                "альбом", "альбома", "альбомы", "album",
                "группа", "группу", "группы", "исполнитель", "исполнителя", "артист", "артиста",
            ],
        );
        if !cleaned.is_empty() {
            return Some(("album", cleaned));
        }
    }
    for p in ["мой плейлист ", "свой плейлист ", "плейлист ", "playlist "] {
        if let Some(rest) = n.strip_prefix(p) {
            return Some(("playlist", rest.trim().to_string()));
        }
    }
    if [
        "daily discovery",
        "дейли дискавери",
        "дискавери",
        "микс дня",
        "ежедневный микс",
        "my mix",
        "мой микс",
        "микс ",
        "микс",
    ]
    .iter()
    .any(|w| n.contains(w))
    {
        return Some(("mix", n));
    }
    for p in [
        "популярные песни группы ",
        "популярные треки группы ",
        "лучшие песни группы ",
        "лучшие треки группы ",
        "популярные песни ",
        "популярные треки ",
        "лучшие песни ",
        "лучшие треки ",
        "хиты группы ",
        "песни группы ",
        "треки группы ",
        "топ треков группы ",
        "топ песен группы ",
        "топ треков ",
        "топ песен ",
        "хиты ",
        "лучшее ",
        "песни ",
        "треки ",
        "исполнитель ",
        "исполнителя ",
        "артист ",
        "артиста ",
        "группа ",
        "группу ",
        "группы ",
        "artist ",
        "band ",
    ] {
        if let Some(rest) = n.strip_prefix(p) {
            return Some(("artist", rest.trim().to_string()));
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn liked_query_matches_my_playlist_and_favorites_only() {
        for q in [
            "мой плейлист",
            "Включи мой плейлист.",
            "поставь мой плейлист вперемешку",
            "мои песни",
            "мои треки",
            "мне нравится",
            "любимые песни",
            "включи мою музыку на тидале",
            "плейлист мои песни",
            "плейлист мой плейлист",
            "включи плейлист мои треки",
            "my playlist",
            "my tracks",
        ] {
            assert!(is_liked_query(q), "expected liked query for: {q}");
        }
        for q in [
            "мой плейлист To Jhon",
            "плейлист My Top",
            "My Mix 1",
            "плейлист для бега",
        ] {
            assert!(!is_liked_query(q), "expected NOT liked query for: {q}");
        }
    }
}
