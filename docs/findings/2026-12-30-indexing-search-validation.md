# Indexing & Live Search Validation — Findings (36.8k → 265k Docs)

**Date:** 2026-12-30
**Branch:** `feat/indexing`
**Pipeline:** `ParsedPageReaderWorker` → `DocumentTokenizerWorker` → `SegmentWriterWorker` (`float16` + LEB128 delta-varint `bytearray`)
**Ranking Tested:** Hybrid `finalScore = bm25f + 0.35 × prLog` (`prLog` scaled `0..10` from `docmeta.bin` `authorityScore`, `minLog=-12.00`, `maxLog=-2.05` at 265k)

*(Note: all queries ran read-only across completed immutable segments while the full `index.py` build continued running in the background. `terms.bin` scans in the scratch script are linear Python reads without an FST/hash lookup yet.)*

---

## 1. Headline Findings

1. **Search quality jumped dramatically from `36.8k` → `265k` docs.** Sidebar/widget noise vanished completely on `"ariana grande"` (**10/10** spot-on) and `"albert einstein"` (**10/10** spot-on), and `"Blackpink"` jumped from generic mentions to dedicated anniversary/solo-album coverage.
2. **PageRank behaves as textbook IR tie-breaker vs. authority booster.**
   - On specific queries (`"Blackpink"`, `"ariana grande"`), BM25F spread is wide (`14.0 vs 3.2`), so PageRank nudges scores gently (`±1` rank).
   - On broad queries (`"sex"`, `"climate change"`), BM25F scores cluster tightly, so PageRank lifts authoritative domains (`bbc.co.uk`, `ncbi.nlm.nih.gov`, `theguardian.com`, `en.wikipedia.org`, `facebook.com/UNclimatechange`).
3. **Encoding is compact & matches extracted doc size.** Encoded `postings.bin` (`float16` + varint `docId` + `fieldMask`) = **`4.25 B/posting`**; `positions.bin` = **`~2.1 B/position`**; total = **`~4.0 KB/doc`** (roughly matching `4.4 KB` median `.pb.zst` documents).
4. **4 concrete ranking gaps surfaced** by the 265k test: host saturation on page 1, navigational domain-query confusion (`youtube.com`, `github.com`), slightly aggressive `alpha=0.35` on mega-hubs, and low-value utility/namespace URLs (`github.com/login`, `youtube.com/redirect`, Wikipedia `Talk:`/`Template:`/`Category:`).

---

## 2. Corpus Scale & Query Latency (`265,000` Docs, `53` Segments)

Single-pass `terms.bin` scan for all 9 queries (14 unique tokens): **`15.20s`**.

| Query | Tokens | Document Frequency (`df`) | Total Matches | Scoring Latency (Python) |
| --- | --- | --- | ---: | ---: |
| `"Blackpink"` | `['blackpink']` | `53` | `53` | **`25 ms`** |
| `"ariana grande"` | `['ariana', 'grande']` | `482`, `3,066` | `3,308` | **`72 ms`** |
| `"sex"` | `['sex']` | `7,359` | `7,359` | **`77 ms`** |
| `"taylor swift"` | `['taylor', 'swift']` | `7,587`, `3,634` | `9,930` | **`81 ms`** |
| `"python"` | `['python']` | `2,080` | `2,080` | **`89 ms`** |
| `"albert einstein"` | `['albert', 'einstein']` | `4,019`, `4,041` | `6,998` | **`93 ms`** |
| `"climate change"` | `['climate', 'change']` | `19,279`, `55,029` | `62,372` | **`209 ms`** |
| `"youtube.com"` | `['youtube', 'com']` | `15,757`, **`165,700`** | `168,838` | `596 ms` |
| `"github.com"` | `['github', 'com']` | `4,101`, **`165,700`** | `167,040` | `698 ms` |

*(Splitting domain queries on `.` makes `'com'` match **`62.5%`** of the entire corpus, multiplying scan latency `~7×`.)*

---

## 3. Quality Progression: `36.8k` vs. `265k` Docs

### `"Blackpink"`
- **At `36.8k` (`df=10`):** `#1` `uproxx.com` (listicle/music tag), `#2` `thestandard.com.hk` (passing mention), `#3–#8` `thejakartapost.com` section pages with `?utm_source=...` sidebar mentions.
- **At `265k` (`df=53`):** `#1` `thejakartapost.com` (*"Why was Blackpink's 10th anniversary so hard to pull off?"*, `T+H1+B`), `#2` `thejakartapost.com` (*"Jisoo, Lisa and Jennie keep the music going..."*, `T+H1+U+B`), `#4` `billboard.com` (*"JISOO Reveals 'Blur' Album Title"*), `#7` `billboard.com` (*"Best K-Pop Songs of 2025"*).

### `"ariana grande"`
- **At `36.8k` (`df=52 / 443`):** `#1` `variety.com` (concert film), `#2` `rottentomatoes.com` (*Focker In-Law*), but `#10–#11` (`history.com`) and `#13–#20` (`nbcnews.com` unrelated videos) were sidebar/widget mentions.
- **At `265k` (`df=482 / 3,066`):** **10/10 genuine Ariana Grande pages** (`capitalfm.com`, `today.com`, `fandango.com`, `rottentomatoes.com`, `nbc.com`, `deadline.com`, `variety.com`, `rnz.co.nz`, `nbcnews.com`, `vulture.com`). Zero sidebar noise.

### `"sex"` (Pure BM25F vs. Hybrid `alpha=0.35`)
- **At `36.8k` (`df=1,008`):** PageRank lifted `bbc.com` (`#9 → #3`, `+6`) and `ncbi.nlm.nih.gov/books/NBK222288/` (`#11 → #4`, `+7`) while pushing paginated `livescience.com/.../page/9` and `page/5` down (`-4`).
- **At `265k` (`df=7,359`):** `theguardian.com/lifeandstyle/sex` (`#1`), `wikidata.org/wiki/Q142839520` (`#3`, `+21`), `bbc.co.uk/programmes/...` (`#7`, `+27`), `wwwnc.cdc.gov/travel/page/sex-tourism` (`#8`). However, `theguardian.com` occupied 6 of the top 10 slots without a per-host diversity cap.

---

## 4. Additional `265k` Query Spot Checks

- **`"albert einstein"` (`6,998` matches):** **10/10 spot-on** — `books.google.com` (3 books, `+6`), `wikidata.org/wiki/Q937` (`#4`), `en.wikiversity.org` (`#5`), `gutenberg.org/ebooks/author/1630` (`#6–#7`), `albert-einstein.org` Archives (`#8`), *Relativity* (`#9–#10`).
- **`"taylor swift"` (`9,930` matches):** **10/10** official YouTube music videos (`+38` to `+60` from PageRank), but 100% single-host saturation — plus exact alias duplicate `youtu.be/-CmadmM5cOk` (`#4`) and `youtube.com/watch?v=-CmadmM5cOk` (`#5`).
- **`"climate change"` (`62,372` matches):** `#1` `facebook.com/UNclimatechange` (**`+482`** from PageRank!), `#4` `youtube.com/watch?v=RkSsJRsVM-0` (**`+476`**), remaining 8/10 `en.wikipedia.org` (including `Category:`, `Portal:`, `Template:`, and `Talk:2026 in climate change`).
- **`"python"` (`2,080` matches):** 7/10 `github.com/topics/*` (`lightgbm`, `geophysics`, `geoscience`, `ml`, `spanish`, `polish-language`) + 3/10 `github.blog/changelog/*`. High GitHub authority (`+35` to `+110`) pushed `python.org` out of the Top 10.
- **`"youtube.com"` (`168,838` matches):** `#1` `facebook.com/youtube` (`+45`), `#2–#4, #7` `support.google.com/youtube`, `#5` `youtube.com/about/`, `#10` `youtube.com/redirect?...`.
- **`"github.com"` (`167,040` matches):** `#1–#2, #4–#5, #8–#9` `docs.github.com`, `#3` YouTube tutorial (`+93`), `#6` `github.com/login?return_to=...`, `#7, #10` `github.com/customer-stories/team?...`.

---

## 5. Prioritized Ranking & Data Quality Improvements

| # | Issue Observed | Fix |
| ---: | --- | --- |
| 1 | **Single-host monopoly** (`10×` YouTube, `8×` Wikipedia, `6×` Guardian, `10×` GitHub) | Add a **per-host diversity cap** (`max 2–3` results per host on page 1). |
| 2 | **Navigational domain queries** (`youtube.com` → `facebook.com/youtube`, `com` matches `62.5%` of docs) | Detect domain-like queries at query time: apply an **exact-host match boost** and skip scoring the bare TLD token (`com`/`org`). |
| 3 | **Mega-hub PageRank overpowering BM25F** (`+482` jumps, `github.com/topics/*` beating `python.org`) | Lower `alpha` from `0.35` to **`0.15–0.20`** (or use a saturating PageRank boost relative to median rather than global `minLog=-12`). |
| 4 | **Low-value utility & alias duplicates** (`github.com/login`, `youtube.com/redirect`, Wikipedia `Talk:`/`Template:`/`Category:`/`Portal:`, `youtu.be` vs `youtube.com/watch?v=`) | Filter login/redirect/talk/template URLs in `DocumentTokenizerWorker` and canonicalize `youtu.be` video IDs to `youtube.com/watch?v=` before `contentHash` / URL dedup. |
| 5 | **Phrase / proximity scoring** | Use the already-built `positions.bin` to boost exact adjacent matches (`pos(t2) == pos(t1) + 1`) on multi-word queries (`"ariana grande"`, `"albert einstein"`, `"climate change"`). |
| 6 | **Cross-run incremental indexing** | Add `indexed_at TIMESTAMPTZ` on `raw_pages` (keeping `status = 'processed'` intact for PageRank and vectors) and optional `--resume` checkpoints. |
