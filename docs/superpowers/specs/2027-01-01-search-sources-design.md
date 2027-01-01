# Search sources: a seam for multiple search backends

Date: 2027-01-01. Status: accepted. Issue: #955.

## Intent

Stream-name search is AceStream from top to bottom: the engine service, the `/search` response
shape, and both clients. Put it behind a seam so that other backends can be added later, let users
pick one or more sources to search, and show which source each result came from.

This refactor ships exactly one source, `acestream`. Behavior of the existing `GET /search` does
not change.

## Where AceStream leaks today

| Place | Coupling |
| --- | --- |
| `engine/src/acestream_search*` | `SearchService` is a concrete type. Query limits, cache, rate limit, hosts and JSON rendering are all in it. |
| `engine/src/http/search.rs` | `AppState.search` holds that type. The route serves its bytes. |
| `GET /search` | Items carry an `infohash` and no network. `total` and `page_size` count Ace groups, not streams. |
| `compat.search.enabled`, `features.search` | One boolean means both "search exists" and "AceStream search is on". |
| Dashboard `SearchPanel.tsx`, `lib/play/api.ts` | Hardcodes `ih:` and `DEFAULT_NETWORK`, and the text "from the AceStream search service". |
| Android `SearchJson.kt`, `SearchScreen.kt` | Builds `StreamRef.infohash`. One page counter and one total for the whole screen. |

The playback side is already generic: every stream is a `(network, id)` pair, and both clients can
play one. Search only has to return that pair.

## Design

### 1. Two separate concepts

- A **source** is where a result was found (`acestream`).
- A **network** is how it plays (`ace`, `tvbus`).

They are not one-to-one. A future source, such as the saved channel lists, can return both `ace`
and `tvbus` streams. Therefore every result carries its own target, and clients never derive the
network from the source.

### 2. Engine contract

The types go in a new `stream-core::search` module, next to `StreamProvider`. They know nothing
about HTTP, AceStream or caching. Sketch:

```rust
#[async_trait]
pub trait SearchSource: Send + Sync {
    fn id(&self) -> &'static str;      // "acestream": stable, used in URLs and saved choices
    fn name(&self) -> &'static str;    // "AceStream": shown to people
    async fn search(&self, query: &SourceQuery) -> Result<SourcePage, SearchSourceError>;
}

pub struct SourceQuery { pub text: String, pub limit: usize, pub cursor: Option<String> }

pub struct SourcePage {
    pub results: Vec<SearchResult>,
    pub next: Option<String>,          // opaque; only the source that issued it reads it
}

pub struct SearchResult {
    pub network: String,               // the playable target
    pub id: String,                    // "ih:<infohash>" for ace
    pub name: String,
    pub group: Option<String>,         // rows that belong together, e.g. one Ace channel
    pub categories: Vec<String>,
    pub languages: Vec<String>,
    pub countries: Vec<String>,
    pub bitrate: Option<u64>,
    pub availability: Option<f64>,     // 0.0 to 1.0
    pub disabled: bool,
}
```

`SearchSourceError` is a failure kind plus an optional retry delay.

- **Each source owns its cache, limits, deadline and cooldown.** They protect one particular
  upstream, so an AceStream cooldown must never block another source.
- **The engine validates what a source returns** in one shared place: text lengths, no control
  characters, at most 200 results. New sources get these bounds for free.
- **The cursor is opaque** because other backends may not have page numbers. The AceStream source
  encodes its page number and limit in it.

A `SearchSources` registry in `engine` holds the sources in display order with an on/off switch
each. The AceStream adapter stays in `engine`, as `TvbusProvider` does.

### 3. HTTP API

- `GET /search/sources` lists what this engine has, including sources that are off, with the
  property and variable that turn each one on.
- `GET /search/streams?query=&sources=&limit=&cursor=` asks the selected sources together and
  returns **one merged page** (maintainer decision). [native-api.md](../../native-api.md#search-sources)
  has the format.

How the merge behaves:

- **Order.** One entry from each source in turn, keeping each source's own order and each group
  together. Relevance scores are not comparable across backends, so none is claimed.
- **Failure.** The answer is `200` with an `error` and `retry_after` on the source that failed.
  Bad requests are `400`, and a search with nothing turned on is `404`.
- **Waiting.** The page waits for the slowest selected source, cut off at 12 seconds. That is the
  price of one merged page; AceStream usually answers well within its own 10-second deadline.
- **Paging.** `next` holds one position per source. A failed source keeps its position, so the next
  page retries it instead of silently leaving it out.
- **No total.** Sources count different things.

### 4. Compatibility and configuration

- `GET /search` keeps its parameters, response, status codes and gate. It and the `acestream`
  source are the same object, so they share its cache and rate limit.
- `compat.search.enabled` and `OUTPACE_COMPAT_ACESTREAM_SERVICES` keep their names and mean "the
  AceStream source is on". Each later source gets its own default-off setting. There is no global
  search switch.
- `GET /engine` keeps `features.search` with its current meaning and gains
  `features.search_sources`, the ids of the sources that are on.
- Private peer mode keeps AceStream search unavailable. Each later source decides for itself.

### 5. Clients

Same behavior in the dashboard and the Android app:

- A multi-select of sources under the search box, also with a single source (maintainer decision).
  Every enabled source is selected at first, the choice is remembered per engine, and one source
  always stays selected. Sources that are off are shown disabled.
- A source label on every result.
- Errors and waits per source, next to the results of the others.
- **Load more** while the engine returns a cursor.

Both clients support engines without the new routes: the dashboard recommends v1.6.0 or newer, and
the app runs engines from v1.0.0 and remote ones. When `GET /search/sources` is missing they use
the old `/search` as the single `acestream` source. That fallback stays in the API layer.

The dashboard mock and the Android tests get a second, synthetic source, so that selecting several,
partial failure and mixed results are tested before a second real source exists.

## Out of scope

Any second real backend, user-supplied search endpoints, cross-source ranking and deduplication,
category filters in the new route, and searching several engines at once. The same stream found by two
sources stays as two results; revisit that with the second source.

The saved channel lists are a good candidate for the second source. They already have name search
(`GET /channels?q=`), need no external service, and return two networks, which would test the
source/network split.
