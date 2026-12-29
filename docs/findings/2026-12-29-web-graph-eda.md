# Web Graph EDA — Findings from 726,483 Crawled Pages

**Date:** 2026-12-29
**Branch:** `feat/pagerank`
**Corpus:** `726,483` extracted pages (`81,473,816` raw links, `4,018.3 MB` compressed `.pb.zst` read from `moomle-parsed`)
**Graph Artifacts:** `data/pagerank/edges/*.parquet` (`9.3 MB`), `data/pagerank/ranks.parquet` (synced to PostgreSQL `authority_ranks`)
**Scoring Formula:** DuckDB AuthorityRank (`damping=0.85`, `maxIterations=50`, `tolerance=1e-6`, `nofollowWeight=0.0`, `virtualOutFloor=50.0`, `inDegreeBlend=LN(2 + inDegree)`, `reservedPaths` prefix-folded via [authorityRules.json](file:///D:/Projects/moomle-crawler/authorityRules.json)) — converged in **`19` iterations (`3.35s`, `l1Delta=9.64e-07`, `SUM(rankScore)=1.00000000`)**.

---

## Executive Summary — 10 Surprising Facts About Our Web

1. **44.5% of the web's authorities are not bare domains.** `146,147` of `328,169` ranked nodes are multi-tenant subdomains or path-scoped channels/repos/wikis (`goodreads.com/*`, `instagram.com/*`, `github.com/*`, `youtube.com/*`, `flickr.com/*`, `huggingface.co/*`, `*.wikipedia.org`, `*.substack.com`, etc.). Bare 2-label domains are only `55.47%`.
2. **23 Big-Tech/social giants outweigh ALL `.edu`, ALL `.gov`, and ALL Wikimedia projects combined.** Those 23 nodes (`0.007%` of the graph) hold **`2.27%` of total rank mass** and **`51,097` inbound authority edges** (`8.41%` of all edges) vs. `1.87%` rank and `28,005` edges for `3,919` combined Wikimedia + `.edu` + `.gov` nodes.
3. **Wikipedia is a one-way "trust capacitor."** `en.wikipedia.org` marks **`86.9%`** of its `464,230` outbound cross-authority links as `nofollow`, while **receiving `96.4%` dofollow** (`538,368` dofollow vs. `19,839` nofollow).
4. **The top 6 pure-nofollow pipes are a single publishing syndicate.** `allrecipes.com`, `seriouseats.com`, and `simplyrecipes.com` send **`292,188` pure-`nofollow` links** to `myrecipes.com` (`100.0%` nofollow) and `people.inc` (`99.7%` nofollow).
5. **The web is 81.7% single-citation leaves.** `268,113` nodes have `inDegree = 1`, `93.11%` have `inDegree <= 2`, and `88.78%` are dangling (`outDegree = 0`). Only **`7.49%` (`24,566` nodes)** form the active core (`in > 0` and `out > 0`).
6. **Extreme Pareto concentration.** The top **`0.1%` (`328` nodes)** collect **`17.45%`** of all inbound authority edges; the top **`1%` (`3,281` nodes)** collect **`32.02%`**.
7. **The web barely links back.** Only **`4.60%`** of dofollow edges are reciprocal (`13,966` mutual pairs out of `607,244`), and the strongest mutual pairs are almost entirely corporate sibling networks and Wikimedia sister wikis.
8. **`.gov` gets 5.7× more referring authorities per domain than `.com`.** Despite being just `0.35%` of nodes (`1,147`), `.gov` leads every TLD in average `inDegree` (`9.62`) and average `logScore` (`1.043`), ahead of `.edu` (`7.14`), `.ac.uk` (`5.11`), and `.gov.uk` (`3.88`).
9. **Open-web glue outranks Big Tech hardware.** `creativecommons.org` (`#12`, `in=1,192`) and `doi.org` (`#14`, `in=853`) outrank `apple.com` (`#21`) and `microsoft.com` (`#24`) — purely from license badges and academic DOIs.
10. **Digital amber survives in the link graph.** Google's deprecated `goo.gl` shortener is still `#13` overall (`in=1,299`, `out=1`), linked from well over a thousand distinct authorities.

---

## 1. Macro Graph Anatomy

| Metric | Value | Share / Note |
| --- | ---: | --- |
| Folded reserved keys | `248` | Collapsed via [authorityRules.json](file:///D:/Projects/moomle-crawler/authorityRules.json) |
| Total nodes (dofollow graph) | `328,169` | `146,147` (`44.53%`) multi-tenant / `182,022` (`55.47%`) bare 2-label |
| Dangling nodes (`out = 0`) | `291,338` | `88.78%` (frontier boundary / uncrawled targets) |
| Source-only nodes (`in = 0`) | `12,265` | `3.74%` |
| Active core (`in > 0` & `out > 0`) | `24,566` | `7.49%` |
| Unique folded edges (all) | `807,485` | `607,244` dofollow (`75.20%`) / `200,241` nofollow-only (`24.80%`) |
| Mixed edges (both do & nofollow) | `13,238` | `1.64%` of all edges |
| Raw cross-authority links | `10,702,730` | `8,494,159` dofollow (`79.36%`) / `2,208,571` nofollow (`20.64%`) |
| Average graph density (`E_dof / N`) | `1.85` | dofollow edges per node |
| Reciprocal dofollow pairs (`A <-> B`) | `13,966` | `4.60%` of all dofollow edges |
| `SUM(rankScore)` | `1.00000000` | Exact probability conservation |

```mermaid
flowchart LR
    S["Sources (in=0)<br/>12,265 nodes (3.7%)"] --> C["Active Core (in>0, out>0)<br/>24,566 nodes (7.5%)"]
    C --> D["Dangling Frontier (out=0)<br/>291,338 nodes (88.8%)"]
    S -.-> D
```

> [!NOTE]
> The ~`70.7M` remaining raw links out of `81.5M` scanned were intra-authority self-links (`srcKey == dstKey`), cleanly dropped during edge construction so site navigation cannot inflate authority.

---

## 2. Degree Distribution & Pareto Concentration

- **`inDegree` (all `328,169` nodes):** avg `1.85` · median `1` · p75 `1` · p90 `2` · p95 `3` · p99 `13` · p99.9 `85` · max **`18,960`** (`facebook.com`).
  - `268,113` nodes (`81.70%`) have `inDegree = 1`.
  - `305,565` nodes (`93.11%`) have `inDegree <= 2`.
- **`outDegree` (non-dangling, `36,831` nodes):** avg `16.49` · median `5` · p90 `22` · p99 `151` · max **`28,854`** (`goodreads.com`).
  - `3,275` nodes (`8.89%` of non-dangling) link out to only a single external authority (`outDegree = 1`).
- **Concentration:**
  - Top `0.01%` (`32` nodes): **`2.72%`** of rank mass
  - Top `0.1%` (`328` nodes): **`4.20%`** of rank mass · **`17.45%`** of all inbound edges
  - Top `1%` (`3,281` nodes): **`7.69%`** of rank mass · **`32.02%`** of all inbound edges
  - Top `10%` (`32,816` nodes): **`20.61%`** of rank mass · **`50.90%`** of all inbound edges

### Log-Score Histogram (`0–10`)

```mermaid
xychart-beta
    title "Node Count by Log-Score Bucket (log10, 0-10)"
    x-axis ["0-1", "1-2", "2-3", "3-4", "4-5", "5-6", "6-7", "7-8", "8-9", "9-10"]
    y-axis "Nodes" 0 --> 320000
    bar [307361, 18725, 1589, 374, 80, 22, 12, 3, 2, 1]
```

*(Note: bucket `10-11` contains the single max-score anchor `facebook.com` at `logScore=10.00`, placed in the rightmost bin above for display.)*

---

## 3. Top Authorities & Impact of Virtual Out-Degree Floor

Adding `virtualOutFloor=50.0` + `LN(2 + inDegree)` blending solved the single-node funnel distortion caused by partially crawled mega-hubs (especially `facebook.com`, which has `in=18,960` and only `out=8`, `in/out = 2,370`):
- Eliminated `meta.com` (`#4` → dropped out of Top 20), `messenger.com` (`#8`), `facebook.com/groups/fbdevelopers` (`#10`), `github.com/facebookresearch` (`in=2`), and `youtube.com/@aiatmeta` (`in=1`).
- Cut convergence time from `30+` iterations (`l1=1.03e-06`, non-converged) to **`19` iterations (`l1=9.64e-07`, converged)**.

### Top 30 Authorities Overall

| # | Authority | `rankScore` | `logScore` | `inDegree` | `outDegree` | Dofollow In-Links |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | `facebook.com` | `0.008962` | `10.00` | `18,960` | `8` | `388,320` |
| 2 | `google.com` | `0.003787` | `9.00` | `8,369` | `2,798` | `243,205` |
| 3 | `youtube.com` | `0.002473` | `8.50` | `5,227` | `88` | `162,289` |
| 4 | `instagram.com` | `0.001483` | `7.90` | `2,490` | `34` | `22,038` |
| 5 | `github.com` | `0.001110` | `7.57` | `1,144` | `5,729` | `139,960` |
| 6 | `bsky.app` | `0.000691` | `7.01` | `1,850` | `14` | `37,326` |
| 7 | `threads.net` | `0.000677` | `6.99` | `1,815` | `0` | `16,090` |
| 8 | `muse.ai` | `0.000633` | `6.91` | `1,671` | `12` | `2,330` |
| 9 | `meta.ai` | `0.000628` | `6.90` | `1,671` | `6` | `2,330` |
| 10 | `pinterest.com` | `0.000607` | `6.86` | `1,738` | `177` | `70,352` |
| 11 | `en.wikipedia.org` | `0.000540` | `6.73` | `1,356` | `73` | `538,368` |
| 12 | `creativecommons.org` | `0.000431` | `6.46` | `1,192` | `408` | `13,398` |
| 13 | `goo.gl` | `0.000413` | `6.41` | `1,299` | `1` | `3,997` |
| 14 | `doi.org` | `0.000379` | `6.31` | `853` | `59` | `53,916` |
| 15 | `flickr.com` | `0.000369` | `6.28` | `488` | `884` | `23,290` |
| 16 | `amazon.com` | `0.000366` | `6.27` | `1,036` | `118` | `83,647` |
| 17 | `flipboard.com` | `0.000350` | `6.22` | `571` | `2,792` | `31,598` |
| 18 | `github.blog` | `0.000316` | `6.10` | `1,000` | `611` | `6,604` |
| 19 | `spotify.com` | `0.000260` | `5.87` | `872` | `120` | `10,160` |
| 20 | `whatsapp.com` | `0.000255` | `5.85` | `722` | `21` | `59,041` |
| 21 | `apple.com` | `0.000252` | `5.84` | `804` | `668` | `12,500` |
| 22 | `wa.me` | `0.000241` | `5.79` | `776` | `7` | `5,049` |
| 23 | `githubstatus.com` | `0.000215` | `5.65` | `1,003` | `20` | `4,790` |
| 24 | `microsoft.com` | `0.000215` | `5.65` | `631` | `641` | `30,788` |
| 25 | `github.community` | `0.000209` | `5.62` | `983` | `4` | `3,732` |
| 26 | `wordpress.com` | `0.000206` | `5.60` | `406` | `63` | `3,274` |
| 27 | `githubuniverse.com` | `0.000203` | `5.58` | `972` | `6` | `2,804` |
| 28 | `medium.com` | `0.000201` | `5.57` | `362` | `1,215` | `21,507` |
| 29 | `wordpress.org` | `0.000187` | `5.49` | `607` | `70` | `2,717` |
| 30 | `nytimes.com` | `0.000183` | `5.46` | `693` | `617` | `7,278` |

> [!TIP]
> Notice why **`muse.ai`**, **`meta.ai`**, **`threads.net`**, **`bsky.app`**, and **`githubstatus.com`** sit so high: site-wide footer badges on high-volume multi-tenant platforms (`instagram.com/*` linking to `meta.ai`/`muse.ai`, `github.com/*` linking to `github.blog`/`githubstatus.com`) create ~`1,000–1,800` distinct cross-authority footer votes even though our scorer already deduplicates repeated links per edge via `LN(1 + dofollow)`.

### Biggest Link Givers & Bridges (`outDegree`)

| # | Authority | `outDegree` | `inDegree` | `logScore` | Role |
| ---: | --- | ---: | ---: | ---: | --- |
| 1 | `goodreads.com` | `28,854` | `220` | `5.33` | Book/author directory |
| 2 | `lonelyplanet.com` | `11,359` | `28` | `2.35` | Travel directory |
| 3 | `smithsonianmag.com` | `7,678` | `110` | `3.20` | Science/history journalism |
| 4 | `github.com` | `5,729` | `1,144` | `7.57` | Code/org hub & bridge |
| 5 | `librarything.com` | `5,729` | `15` | `1.80` | Book cataloging community |
| 6 | `theguardian.com` | `5,513` | `459` | `4.85` | News bridge |
| 7 | `bbc.com` | `5,386` | `493` | `4.88` | News bridge |
| 8 | `livescience.com` | `3,938` | `47` | `2.42` | Science news |
| 9 | `latimes.com` | `3,847` | `191` | `3.69` | News bridge |
| 10 | `stanford.edu` | `3,589` | `430` | `4.87` | Academic bridge |

---

## 4. The `rel="nofollow"` Trust Boundary

Across the entire crawl, **`20.64%` (`2.21M` of `10.70M`)** of raw cross-authority links — and **`24.80%` (`200,241` of `807,485`)** of unique authority edges — are marked `nofollow` and excluded from PageRank.

### Most Defensive Outbound `nofollow` Issuers (≥10k outbound links)

| # | Source Authority | Nofollow / Total | Nofollow % | Targets |
| ---: | --- | ---: | ---: | ---: |
| 1 | `github.com/internetarchive/openlibrary` | `113,617 / 124,632` | **`91.2%`** | `1,217` |
| 2 | `en.wikipedia.org` | `403,499 / 464,230` | **`86.9%`** | `41,042` |
| 3 | `theverge.com` | `17,581 / 21,174` | **`83.0%`** | `943` |
| 4 | `euronews.bg` | `12,840 / 15,631` | **`82.1%`** | `13` |
| 5 | `nih.gov` | `24,810 / 30,537` | **`81.2%`** | `555` |
| 6 | `popphoto.com` | `9,127 / 12,035` | **`75.8%`** | `867` |
| 7 | `wwd.com` | `10,982 / 14,811` | **`74.1%`** | `67` |
| 8 | `wikidata.org` | `136,024 / 183,924` | **`74.0%`** | `11,193` |
| 9 | `allrecipes.com` | `164,369 / 233,012` | **`70.5%`** | `864` |

### Largest Pure-Nofollow Pipes (Cleanly Excluded from Scoring)

1. `allrecipes.com` → `myrecipes.com`: **`76,975`** nofollow links
2. `allrecipes.com` → `people.inc`: **`57,217`** nofollow links
3. `seriouseats.com` → `myrecipes.com`: **`45,202`** nofollow links
4. `seriouseats.com` → `people.inc`: **`34,677`** nofollow links
5. `simplyrecipes.com` → `myrecipes.com`: **`27,490`** nofollow links
6. `simplyrecipes.com` → `people.inc`: **`20,627`** nofollow links
7. `en.wikipedia.org` → `nih.gov`: **`19,425`** nofollow links
8. `en.wikipedia.org` → `scixplorer.org`: **`15,556`** nofollow links
9. `wikidata.org` → `creativecommons.org`: **`13,787`** nofollow links
10. `allrecipes.com` → `magazines.com`: **`11,412`** nofollow links

Notice `myrecipes.com` receives **`153,129` nofollow vs. just `16` dofollow (`100.0%` nofollow)**, and `people.inc` receives **`120,683` nofollow vs. `368` dofollow (`99.7%` nofollow)**. Meanwhile `en.wikipedia.org` receives **`538,368` dofollow vs. `19,839` nofollow (`3.6%` nofollow)** — a massive structural asymmetry.

---

## 5. Big Tech vs. Open Knowledge & TLD Geography

### Cohort Comparison

| Cohort | Nodes | % of Total Rank | Inbound Edges |
| --- | ---: | ---: | ---: |
| 23 Big-Tech / Social giants | `23` | **`2.27%`** | **`51,097`** |
| All `.edu` domains | `1,759` | `0.79%` | `12,566` |
| All `.gov` domains | `1,147` | `0.62%` | `11,036` |
| All Wikimedia projects | `1,013` | `0.46%` | `4,403` |

*(The 23 Big-Tech/Social nodes checked: `facebook.com`, `google.com`, `youtube.com`, `instagram.com`, `threads.net`, `x.com`, `pinterest.com`, `whatsapp.com`, `wa.me`, `amazon.com`, `apple.com`, `microsoft.com`, `linkedin.com`, `tiktok.com`, `reddit.com`, `bsky.app`, `muse.ai`, `meta.ai`, `meta.com`, `fb.com`, `messenger.com`, `spotify.com`, `goo.gl`, `flipboard.com` — 23 present in the dofollow graph.)*

### Highest-Authority TLDs (min 200 nodes)

| # | TLD | Nodes | Avg `inDegree` | Avg `logScore` | Top Representative |
| ---: | --- | ---: | ---: | ---: | --- |
| 1 | `.gov` | `1,147` | **`9.62`** | **`1.043`** | `nih.gov` |
| 2 | `.edu` | `1,759` | **`7.14`** | **`0.922`** | `stanford.edu` |
| 3 | `.ac.uk` | `528` | `5.11` | `0.897` | `ox.ac.uk` |
| 4 | `.gov.uk` | `371` | `3.88` | `0.818` | `www.gov.uk` |
| 5 | `.au` | `740` | `2.67` | `0.725` | `nsw.gov.au` |
| 6 | `.me` | `313` | `5.98` | `0.716` | `wa.me` |
| 7 | `.co` | `5,192` | `2.32` | `0.668` | `huggingface.co` |
| 8 | `.org` | `35,209` | `2.14` | `0.655` | `en.wikipedia.org` |
| — | `.com` *(volume #1)* | `208,345` (`63.49%`) | `1.70` | `0.590` | `facebook.com` |

---

## 6. Multi-Tenant Web Breakdown

`authorityKey` turns monolithic platforms into first-class ecosystems:

| Platform | Authority Nodes | Share of Rank | Top Authority (`inDegree`) |
| --- | ---: | ---: | --- |
| `goodreads.com/*` | `30,873` | `8.32%` | `goodreads.com/group/show_tag` (`109`) |
| `instagram.com/*` | `28,426` | `7.81%` | `instagram.com/flixbus` (`46`) |
| `github.com/*` | `20,021` | `5.59%` | `github.com/huggingface` (`132`) |
| `youtube.com/*` | `12,964` | `3.60%` | `youtube.com/user/smugmug` (`361`) |
| `flickr.com/*` | `5,245` | `1.45%` | `flickr.com/photos/tags` (`358`) |
| `huggingface.co/*` | `4,248` | `1.36%` | `huggingface.co/huggingface` (`139`) |
| `medium.com/*` | `2,055` | `0.59%` | `policy.medium.com` (`215`) |
| `*.blogspot.com` | `1,544` | `0.42%` | `googleblog.blogspot.com` (`10`) |
| `*.wordpress.com` | `1,323` | `0.37%` | `subscribe.wordpress.com` (`331`) |
| `threads.net/@*` | `1,120` | `0.31%` | `threads.net/@whatsapp` (`74`) |
| `*.github.io` | `848` | `0.23%` | `w3c.github.io` (`27`) |
| `reddit.com/r/*` | `749` | `0.21%` | `reddit.com/r/popular` (`37`) |
| `*.substack.com` | `737` | `0.20%` | `open.substack.com` (`11`) |
| `*.wikipedia.org` | `369` | `0.18%` | `en.wikipedia.org` (`1,356`) |
| `*.fandom.com` | `368` | `0.11%` | `community.fandom.com` (`40`) |
| `*.bandcamp.com` | `330` | `0.09%` | `dreamcatalogue.bandcamp.com` (`4`) |

### Highlight Leaderboards

- **Top `.edu`:** `stanford.edu` (`430`), `harvard.edu` (`330`), `mit.edu` (`264`), `uchicago.edu` (`186`), `umich.edu` (`169`), `yale.edu` (`165`), `cornell.edu` (`162`), `berkeley.edu` (`163`), `columbia.edu` (`162`), `academia.edu` (`90`).
- **Top `.gov`:** `nih.gov` (`433`), `nasa.gov` (`377`), `fcc.gov` (`244`), `usa.gov` (`170`), `loc.gov` (`235`), `noaa.gov` (`252`), `cdc.gov` (`196`), `whitehouse.gov` (`176`), `dataprivacyframework.gov` (`105`), `archives.gov` (`150`).
- **Top `.ai`:** `muse.ai` (`1,671`), `meta.ai` (`1,671`), `claude.ai` (`51`), `trinityaudio.ai` (`35`), `perplexity.ai` (`32`), `dimensions.ai` (`12`), `epoch.ai` (`10`), `oecd.ai` (`8`), `order-online.ai` (`6`), `openrouter.ai` (`6`).
- **Top `github.com/*`:** `huggingface` (`132`), `internetarchive/openlibrary` (`54`), `github` (`31`), `alphaxiv/feedback` (`45`), `xe` (`44`), `bluesky-social` (`11`), `github/roadmap` (`25`), `wikimedia` (`30`).
- **Top `youtube.com/*`:** `user/smugmug` (`361`), `user/einfachbusfahren` (`47`), `channel/UCAuerig2N-RZWJT8x75V9yw` (`74`), `@askalphaxiv` (`45`), `user/screenjunkies` (`33`), `@resumeio` (`17`), `@bloomberglp` (`16`).
- **Top `reddit.com/r/*`:** `r/popular` (`37`), `r/teepublic` (`17`), `r/iama` (`14`), `r/announcements` (`11`), `r/askreddit` (`10`), `r/pics` (`8`).
- **Top Substack:** `open.substack.com` (`11`), `garymarcus.substack.com` (`10`), `erictopol.substack.com` (`4`), `paulkrugman.substack.com` (`3`), `marcstein.substack.com` (`3`), `yourlocalepidemiologist.substack.com` (`3`).

---

## 7. Strongest Dofollow Pipes & Reciprocal Pairs

### Top 10 Raw Dofollow Edges

1. `en.wikivoyage.org` → `en.wikipedia.org`: **`176,332`**
2. `indiatimes.com` → `economictimes.com`: **`160,298`**
3. `photius.com` → `theodora.com`: **`81,061`**
4. `en.wikiquote.org` → `en.wikipedia.org`: **`80,496`**
5. `en.wiktionary.org` → `en.wikipedia.org`: **`65,131`**
6. `en.wikinews.org` → `en.wikipedia.org`: **`61,963`**
7. `shopdisney.com` → `disneystore.com`: **`58,529`**
8. `google.com` → `google.co.in`: **`56,981`**
9. `weather.gov` → `noaa.gov`: **`53,070`**
10. `gutenberg.org` → `ibiblio.org` (`52,306`), `kytta.dev` (`51,259`), `amazon.com` (`50,162`), `amazon.co.uk` (`50,160`)

*(Project Gutenberg's download/reader template elevates indie developer domain `kytta.dev` into the same raw-volume tier as Amazon!)*

### Top Mutual Pairs (`min(A→B, B→A)`)

- `photius.com` ↔ `theodora.com`: `81,061` / `35,762`
- `economictimes.com` ↔ `indiatimes.com`: `35,556` / `160,298`
- `noaa.gov` ↔ `weather.gov`: `15,321` / `53,070`
- `cgtn.com` ↔ `news.cgtn.com`: `9,669` / `47,413`
- `africanews.com` ↔ `euronews.com`: `8,328` / `9,853`
- `commons.wikimedia.org` ↔ `en.wikipedia.org`: `23,376` / `8,287`
- `en.wikipedia.org` ↔ `mediawiki.org`: `15,933` / `7,104`
- `thehindu.com` ↔ `thehindubusinessline.com`: `7,630` / `7,058`

---

## 8. Caveats & Next Cleanup Targets

These crawl/normalization artifacts showed up cleanly in the EDA and are straightforward future improvements:

1. **System/utility sub-keys still leaking into multi-tenant tops:**
   - `github.com/organizations`, `github.com/mobile`
   - `goodreads.com/group/show_tag`, `flickr.com/photos/tags`
   - `community/auth/about/utilities.fandom.com`, `policy.medium.com`, `subscribe.wordpress.com`, `open/support/on.substack.com`
   - `youtube.com/channel/UC` (truncated/malformed channel URL)
2. **Crawl-breadth skew on European ccTLDs:** `flixbus.*` is currently `#1` across `.de`, `.it`, `.ca`, `.com.au`, `.fi`, `.se`, `.nl`, and `.at` (and `instagram.com/flixbus` is `#1` on Instagram) simply because FlixBus cross-links every regional domain in its footer. Expanding crawl diversity outside that cluster will naturally dilute this.
3. **Host-folding minor gaps:** `news.cgtn.com` was not folded into `cgtn.com` (sub-domain prefix `news.` outside `languageSubdomainDomains` check or already a link edge before rule addition); `ne.jp` in `.jp` confirms multi-part TLDs (`ac.jp`, `lg.jp`, `gr.jp`, `ne.jp`) can be expanded in `src/frontier/hostUtils.py`.
4. **Directory / outlier review:** High-`outDegree` / low-`inDegree` nodes (`sdaa.org out=2,436 in=1`, `inputyouth.co.uk out=2,101 in=0`, `meijerlab.nl out=1,180 in=1`, `pydantic.dev out=673 in=2`) are mostly legitimate curated resource pages or docs sites — not link farms — which confirms the crawl blacklist is working well.

---

*Generated from [deep_eda_web_graph.py](file:///C:/Users/ivanr/.gemini/antigravity-cli/brain/f79c082b-e291-460c-aed0-f26cc48fb8b2/scratch/deep_eda_web_graph.py) against the updated `authority_ranks` / `ranks.parquet` run (`328,169` nodes, `607,244` dofollow edges).*
