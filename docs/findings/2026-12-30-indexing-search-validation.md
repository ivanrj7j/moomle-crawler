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

---

# Part 2 — Full 623,452-Doc Sharded Index, 40-Query Performance & Ranking Ablation

**Pipeline:** `125` flushed segments (`5.05 GB`) → `SegmentMerger` → **`4` authority-sorted horizontal shards (`3.39 GB`, `5.71 KB/doc`, `-33%`)**
**Test Suite:** **40 queries** across 8 categories (previous 9, health/symptoms incl. `"i have cough"`, everyday how-to/lifestyle, finance, tech, science, people, navigational with `theguardian.com` replacing blocked `reddit.com`, and 10 companies) — fetching top **150** and inspecting top **10** per query.

---

## 6. Final 4-Shard Footprint & Integrity

| Shard | Docs | Terms | `terms.bin` | `postings.bin` | `positions.bin` | `docmeta.bin` | `docstore` | Total |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `shard_0` | `155,863` | `2,561,038` | `139.7 MB` | `298.8 MB` | `401.4 MB` | `6.8 MB` | `18.9 MB` | **`865.6 MB`** |
| `shard_1` | `155,863` | `2,628,958` | `143.5 MB` | `300.4 MB` | `401.6 MB` | `6.8 MB` | `18.9 MB` | **`871.1 MB`** |
| `shard_2` | `155,863` | `2,596,755` | `141.9 MB` | `299.8 MB` | `400.3 MB` | `6.8 MB` | `18.9 MB` | **`867.7 MB`** |
| `shard_3` | `155,863` | `2,603,577` | `142.5 MB` | `299.7 MB` | `402.0 MB` | `6.8 MB` | `18.9 MB` | **`869.9 MB`** |
| **Total** | **`623,452`** | — | **`567.6 MB`** | **`1,198.7 MB`** | **`1,605.3 MB`** | **`27.2 MB`** | **`75.6 MB`** | **`3.39 GB`** |

- Exact doc match (`623,452`), strict descending `authorityScore` (`0.008962 → 0.000000`), sorted `terms.bin`, valid posting/position round-trips, O(1) `docstore.bin` hydration verified across all 4 shards.
- Balanced average document lengths per shard: `[1225.4, 1221.5, 1218.5, 1226.8]`.
- Single-pass `terms.bin` scan (raw bytes + `unpack_from`) across all 4 shards (`~10.4M` term entries): **`1.73–2.79s`**.

---

## 7. Query Performance Progression (Pure Python, `40/40` Exact Top-150 Parity)

| Stage | Min | p50 | Mean | p90 | p95 | Max | Wall Time |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **1. Double Full Sort** (`bm25Rank` + `final`) | `9.3 ms` | `336.3 ms` | `922.0 ms` | `2,322.3 ms` | `2,626.7 ms` | `2,747.8 ms` | `46.77s` |
| **2. Min-Heap (`K=150`)** (plain tuples, cached `minFinal`) | `7.9 ms` | `94.0 ms` | `232.5 ms` | `614.2 ms` | `779.8 ms` | `818.8 ms` | `13.98s` |
| **3. Exact Block-Max WAND** (+ monotonic PR bound) | **`6.2 ms`** | **`25.5 ms`** | **`77.5 ms`** | **`266.3 ms`** | **`286.4 ms`** | **`404.4 ms`** | **`6.88s`** |
| **Speedup (BMW vs. Baseline)** | `1.51×` | **`13.20×`** | **`11.89×`** | **`8.72×`** | **`9.17×`** | **`6.79×`** | **`6.80×`** |

### Stage Bottleneck Breakdown (Mean per Query)
- **Baseline:** `read = 6.7 ms` | `score = 394.4 ms` | `sort = 514.7 ms` (`55.8%`) | `hydrate10 = 6.2 ms`
- **Min-Heap:** `read = 5.9 ms` | `score = 202.8 ms` (`87.2%`, `1.94×` faster from removing 500k-dict GC) | `heap = 18.6 ms` (**`27.7×` faster**) | `hydrate10 = 5.2 ms`
- **Exact BMW:** `read = 3.9 ms` | `bmw = 68.6 ms` | `hydrate10 = 5.1 ms`
  - **Blocks decoded:** `57,158 / 99,279` (**`42.4%` skipped**)
  - **Postings decoded:** `7,301,947 / 12,681,748` (**`42.4%` skipped**)
  - **Postings actually scored:** **`604,016 / 12,681,748` (`4.8%` — `95.2%` pruned)**

### Standout Exact-BMW Query Speedups
| Query | Matches | Blocks Skipped | Scored % | Baseline E2E | BMW E2E | Speedup |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `youtube.com` | `397,922` | `89.7%` | `1.6%` | `2,622.7 ms` | **`26.3 ms`** | **`99.7×`** |
| `github.com` | `393,756` | `94.5%` | `1.1%` | `1,535.0 ms` | **`16.5 ms`** | **`93.0×`** |
| `theguardian.com` | `390,690` | `92.5%` | `3.5%` | `1,515.5 ms` | **`27.8 ms`** | **`54.5×`** |
| `google` | `65,692` | `96.1%` | `3.9%` | `287.4 ms` | **`7.6 ms`** | **`37.8×`** |
| `amazon` | `78,887` | `97.4%` | `2.6%` | `235.7 ms` | **`6.6 ms`** | **`35.7×`** |
| `apple` | `76,276` | `93.8%` | `6.2%` | `227.8 ms` | **`7.7 ms`** | **`29.6×`** |
| `best linux distro for beginners` | `488,494` | `65.9%` | `1.9%` | `2,006.9 ms` | **`79.9 ms`** | **`25.1×`** |
| `symptoms of vitamin d deficiency` | `534,567` | `56.6%` | `2.3%` | `2,141.7 ms` | **`97.6 ms`** | **`21.9×`** |
| `climate change` | `146,310` | `53.4%` | `8.7%` | `1,064.9 ms` | **`50.8 ms`** | **`21.0×`** |
| `what is inflation` | `452,023` | `44.4%` | `2.8%` | `1,880.2 ms` | **`105.8 ms`** | **`17.8×`** |
| `i have cough` | `314,985` | `49.8%` | `3.8%` | `1,369.1 ms` | **`78.1 ms`** | **`17.5×`** |

### Two Tie-Handling Bugs Fixed in BMW Prototype
1. In Step 2 shallow-skip, `active[pivotIdx + 1].curDoc` could tie `pivotDoc`, clamping `nextDoc` to `pivotDoc` and stalling the loop. **Fix:** extend `pivotEnd` across all cursors tied at `pivotDoc` so both `bmUpper` is sound and `nextDoc > pivotDoc` strictly.
2. In Step 2 advance fallback, picking the highest-`termMax` cursor in `range(pivotIdx)` could select a cursor already tied at `pivotDoc` (no-op). **Fix:** filter strictly to `active[i].curDoc < pivotDoc`.

*(Remaining tail of `264–404 ms` is solely 4–5 stopword-heavy multi-term queries: `how does the internet work` `404 ms`, `best time to visit japan` `307 ms`, `why is the sky blue` `285 ms`, `how to tie a tie` `285 ms`, `how to save money` `264 ms`.)*

---

## 8. 40-Query Ranking Ablation & Polish Tweaks

Tested on the exact top-150 candidates from the BMW run (`4.63s` total, including **`2,945 ms` / `111.5 MB`** to read real body positions from `positions.bin` for all `64` unique multi-word query tokens across top-150 candidates).

| Config | Hosts@10 | FB `#1` | Bsky `#1` | YT / 400 | Dupes Removed | Exact Phrase @10 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| **Base** (`alpha=0.35`, no dedup/cap/nav/phrase) | `5.33` | `6` | `2` | `50` | `0` | `0` |
| **A** (`alpha=0.12` + canonical dedup + `hostCap=2`) | `7.58` | `1` | `1` | `16` | `119` | `0` |
| **B** (`A` + nav/brand boost + wiki/utility penalties) | `7.50` | **`0`** | **`0`** | `16` | `240` | `0` |
| **C** (`B` + title & `positions.bin` phrase/proximity) | **`7.60`** | **`0`** | **`0`** | **`14`** | **`240`** | **`106`** |

**`alpha` sweep on Config C:** `0.08 → hosts@10=7.60, YT=11` | **`0.12 → hosts@10=7.60, YT=14`** | `0.15 → hosts@10=7.58, YT=18` | `0.20 → hosts@10=7.55, YT=22` (all keep `FB #1 = 0`, `Bsky #1 = 0`, `Exact Phrase @10 = 106`).

### Polish Tweaks Applied to Config C
- Added `tab` to `STRIP_PARAMS` (collapses `youtube.com/?tab=p1` with `youtube.com/`).
- Added `/wiki/help:` to `WIKI_BAD_NS` (`-1.8`).
- Added `UTILITY_BAD_PATHS` (`/privacy`, `/privacy-policy`, `/privacystatement`, `/cookies`, `/cookie-policy`, `/cookies-policy`, `/legal/`, `/terms`, `/login`, `/signin`, `/signup`, `/sitemap`, `/permissions/`, `/share`, `/redirect`) at **`-1.2`**.
- **Skipped brand/domain `nav` boost whenever `isUtility` is true** — prevented boosted legal pages from beating real content (`spotify.com/us/legal/privacy-policy` dropped `#1 → #7`, lifting `newsroom.spotify.com` to `#1`).

### Key Before → After Quality Wins (`Base` → `Config C`)
- **Navigational / brand hijacks eliminated:** `python` (`github.com/topics/data-science` → **`python.org` `#1–#2`**, Wikipedia `#3`), `apple` (`10/10` YT → **`apple.com` `#1–#2`**, `support.apple.com`, `tv.apple.com`), `microsoft` (`6/10` FB → **`microsoft.com` `#1–#2`**, `learn.microsoft.com`), `amazon` (FB → **`amazon.com` `#1–#2`**, AWS `#3–#4`), `netflix` (`10/10` YT → **`netflix.com` `#1–#2`**, `8` hosts), `openai` (FB → **`openai.com` `#1–#2`**), `spotify` (privacy policy → **`newsroom.spotify.com` `#1`**), `youtube.com`/`github.com` (FB → **official domain `#1–#3`**), `wikipedia.org`/`theguardian.com` (`bsky.app` → **official domain `#1–#2`/`#1–#5`**).
- **Entity disambiguation & diversity:** `apple`, `amazon`, and `tesla` cleanly resolved to the companies; `taylor swift` went from `1` host → **`10/10` unique hosts**; `climate change` lifted `en.wikipedia.org`, `eea.europa.eu`, `science.nasa.gov`, `climate.nasa.gov`, and `un.org` (`7` hosts); `sony` collapsed 3 identical Amazon affiliate `?tag=` URLs to 1; `best time to visit japan` put `The best time to visit Japan` (`TP,TC,BP,SP`) at `#1` (`2 → 7` hosts).
- **Phrase / proximity (`positions.bin`):** `easy pasta recipe` (**`#1–#4` all exact phrase**), `how to save money` (**`#1–#4` all exact phrase**), `what is inflation` (**`#1` Definition of Inflation**), `black holes explained` (**`#1` Black holes explained for beginners**), `why is the sky blue` (**Britannica, Stanford Solar Center, NASA+, NOAA**, `10/10` hosts), `how to tie a tie` (**`#1` Wikibooks**, pushing `"Family Ties"` & `"strained ties"` to `#9–#10`).

### Observations for Planning Next
1. **Dictionary lookup & positions indexing:** `terms.bin` is currently linear-scanned (`~1.7–2.8s`), and `positions.bin` is flat per term (`~106 ms`/multi-word query amortized). An in-memory `terms.fst` (or prefix index) + block-indexed `positions.bin` will bring full end-to-end query latency (including phrase reranking) well under `<30–50 ms` even in Python, and single-digit `ms` in Rust.
2. **High-DF stopword tail & bare TLDs:** `4–5` stopword-heavy queries remain at `264–404 ms` in Python; `min-should-match` / stopword pruning / skipping bare TLDs (`com`, `org`) on domain queries will collapse that tail.
3. **Minor crawl artifact:** 2 `reddit.com` links still appeared deep in results (`how to learn guitar #9`, `how does the internet work #10`), likely queued before the block rule.
4. **Canonicalization opportunities:** collapsing `m.`/`www.`/`youtu.be`, stripping `tab`/`tag`/`utm_*`/`useparsoid`, and filtering non-article/utility paths directly at **index time** (in `DocumentTokenizerWorker`) shrinks the index and eliminates duplicate work at query time.
