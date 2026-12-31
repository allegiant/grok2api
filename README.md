<p align="center">
  <img alt="Grok2API" src="./frontend/public/grok2api.png" width="720" />
</p>

<p align="center">
  <strong>A multi-account API gateway for Grok Build, Grok Web, and Grok Console</strong>
</p>

<p align="center">
  English | <a href="./README.zh-CN.md">简体中文</a>
</p>

<p align="center">
  <a href="./backend/go.mod"><img alt="Go" src="https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white" /></a>
  <a href="./frontend/package.json"><img alt="React" src="https://img.shields.io/badge/React-19-61DAFB?logo=react&logoColor=111827" /></a>
  <a href="https://github.com/chenyme/grok2api/pkgs/container/grok2api"><img alt="Docker" src="https://img.shields.io/badge/Docker-amd64%20%7C%20arm64-2496ED?logo=docker&logoColor=white" /></a>
</p>

<p align="center">
  <a href="https://trendshift.io/repositories/19868?utm_source=repository-badge&amp;utm_medium=badge&amp;utm_campaign=badge-repository-19868" target="_blank" rel="noopener noreferrer"><img src="https://trendshift.io/api/badge/repositories/19868" alt="chenyme%2Fgrok2api | Trendshift" width="250" height="55"/></a>
</p>

> [!TIP]
> Check out [DEEIX-AI / DEEIX-Chat](https://github.com/DEEIX-AI/DEEIX-Chat), a lightweight, integrated AI platform for model routing, chat, files, tools, billing, identity, and operations.

> [!NOTE]
> This project is for technical research and learning purposes only. Please comply with Grok's official terms of use and local laws when using it; otherwise, you will be solely responsible for all consequences!



## Sponsors

> [Want to sponsor this project?](mailto:chenyme03@gmail.com)


<table>
<tr>
<td width="200" align="center" valign="middle"><a href="https://www.packyapi.com/register"><img src="frontend/public/sponner/packycode.png" alt="PackyCode" width="180"></a></td>
<td valign="middle">PackyCode is a stable and professional API relay for Claude Code, Codex, Gemini, and leading Chinese models. With fast unified access, full-stack observability, risk controls, elastic scaling, and cost optimization, it delivers a smooth developer experience. <a href="https://www.packyapi.com/register">Sign up here</a> to bring production-ready AI into your workflows.</td>
</tr>
<tr>
<td width="200" align="center" valign="middle"><a href="https://github.com/DEEIX-AI/DEEIX-Chat"><img src="frontend/public/sponner/deeix-chat_deeix-ai.png" alt="DEEIX AI / DEEIX Chat" width="160"></a></td>
<td valign="middle">DEEIX-Chat is an open-source, self-hostable AI Chat platform for individuals, teams, and enterprises that need stable, long-term, unified access to multiple models. It brings models, conversations, files, tool calling, and administration together in one deployable and extensible system. Click <a href="https://github.com/DEEIX-AI/DEEIX-Chat">here</a> to start deploying.</td>
</tr>
<tr>
<td width="200" align="center" valign="middle"><a href="https://www.right.codes/register"><img src="frontend/public/sponner/rightcode.jpg" alt="RightCode" width="160"></a></td>
<td valign="middle">Right Code is an enterprise-grade AI Agent distribution platform that primarily provides stable access services for Claude Code, Codex, Gemini, and other models. It supports invoicing and dedicated one-to-one assistance for enterprises and teams. Thanks to Right Code for providing token support. Click <a href="https://www.right.codes/register">here</a> to register and get started.</td>
</tr>
</table>

<br>


## Overview

Grok2API is a Go gateway with a built-in React admin console. It manages independent Grok Build, Grok Web, and Grok Console account pools and exposes unified OpenAI- and Anthropic-compatible APIs.

### Architecture

```mermaid
flowchart LR
    %% Color definitions
    classDef access fill:#e1f5fe,stroke:#01579b
    classDef core fill:#fff3e0,stroke:#e65100
    classDef providers fill:#f3e5f5,stroke:#4a148c
    classDef infra fill:#e8f5e9,stroke:#1b5e20
    classDef upstream fill:#fce4ec,stroke:#880e4f

    subgraph Access["Access Domain"]
        direction LR
        Clients["API Clients"]
        Admin["React Admin"]
    end

    subgraph Core["Gateway Core Domain"]
        direction LR
        Management["Management Services<br/>Accounts · Models · Keys · Settings"]
        Sync["Account Sync<br/>Credentials · Quota · Models"]
        Gateway["Gateway Service<br/>Protocols · Routing · Selection · Retry"]
        Audit["Audit Service<br/>Usage · Client Billing"]
        Management --> Sync
        Gateway -.-> Audit
    end

    subgraph Providers["Provider Channel Domain"]
        direction LR
        Registry["Provider Registry"]
        Build["Grok Build<br/>OAuth · Dynamic Models · Billing"]
        Web["Grok Web<br/>SSO · Remote Quota · Media"]
        Console["Grok Console<br/>SSO · Local Window · Stateless"]
        Registry --> Build
        Registry --> Web
        Registry --> Console
    end

    subgraph Infra["Shared Infrastructure Domain"]
        direction LR
        Egress["Egress Manager<br/>Scopes · Proxy Pool · Fallback · Clearance"]
        Database[("SQLite / PostgreSQL")]
        Runtime[("Memory / Redis")]
    end

    Upstream["🌐 Grok Upstream"]

    %% Cross-domain calls
    Clients --> Gateway
    Admin --> Management
    Gateway --> Registry
    Sync --> Registry
    Build -->|grok_build| Egress
    Web -->|grok_web / asset| Egress
    Console -->|grok_console| Egress
    Egress --> Upstream
    Management --> Database
    Audit --> Database
    Gateway <--> Runtime

    %% Application styles
    class Clients,Admin access
    class Management,Sync,Gateway,Audit core
    class Registry,Build,Web,Console providers
    class Egress,Database,Runtime infra
    class Upstream upstream
```



The Gateway routes requests through the Provider Registry. Account Sync refreshes credentials, quota, and models. Each Provider keeps independent account state and uses an isolated egress scope; usage, audits, and client billing are finalized after the request.

### Core capabilities


| Area       | Capabilities                                                                                                                            |
| ---------- | --------------------------------------------------------------------------------------------------------------------------------------- |
| APIs       | Responses, Chat Completions, Anthropic Messages, Images, and asynchronous Videos                                                        |
| Clients    | Codex, Claude Code, OpenAI-compatible SDKs, and Anthropic-compatible SDKs                                                               |
| Accounts   | Bulk import/export, quota sync, credential renewal, conversion, tools, and cleanup                                                      |
| Routing    | Model discovery, Provider pinning, sticky sessions, quota/concurrency guards, and bounded failover                                      |
| Sessions   | Stored responses, compact, prompt-cache affinity, and optional reasoning replay                                                         |
| Media      | Image generation/editing, video jobs, local archiving, and URL/Base64/SSE output                                                        |
| Egress     | HTTP/SOCKS/Resin and Trojan/VLESS/Shadowsocks/VMess tunnels, subscriptions, probes, proxy pools, allocation, fallback, and FlareSolverr |
| Operations | Dashboard, model routes, client keys, audits, runtime settings, and media libraries                                                     |




### Provider boundaries


| Provider     | Authentication       | Models                     | Main capabilities                                                                     |
| ------------ | -------------------- | -------------------------- | ------------------------------------------------------------------------------------- |
| Grok Build   | OAuth / Device OAuth | Discovered per account     | Responses, Chat, Messages, compact, stored responses, paid-account video              |
| Grok Web     | SSO                  | Built-in, filtered by tier | Responses, Chat, Messages, stored responses, images, image editing, video             |
| Grok Console | SSO                  | Built-in                   | Stateless Responses, Chat, Messages, images, image editing, video, TTS, STT, Realtime |


Each Provider keeps its own credentials, quota, health, cooldown, concurrency, and model capabilities. Account retries stay within one route; when one public model ID intentionally aggregates multiple routes, the gateway may select another schedulable route without mixing Provider state.

## Quick start

Official images support `linux/amd64` and `linux/arm64`.

```bash
git clone https://github.com/chenyme/grok2api.git
cd grok2api
cp config.example.yaml config.yaml
```

Generate secrets and place them in `config.yaml`:

```bash
openssl rand -hex 32
openssl rand -base64 32
```

```yaml
secrets:
  jwtSecret: "replace-with-the-generated-hex-value"
  credentialEncryptionKey: "replace-with-the-generated-base64-key"

bootstrapAdmin:
  username: "admin"
  password: "replace-with-a-strong-password"
```

Start the service:

```bash
docker compose pull
docker compose up -d
docker compose logs -f grok2api
```

Open `http://127.0.0.1:8000`. The image already includes the frontend; SQLite data and local media are stored in the Compose volume.

### Run from source

```bash
cp config.example.yaml config.yaml
make run
```

For frontend development:

```bash
cd frontend
pnpm install
pnpm dev
```



## Set up the gateway

1. Sign in with the bootstrap administrator.
2. Connect a Build, Web, or Console account.
3. Wait for its quota and model capabilities to sync.
4. Review the public routes under **Model Routes**.
5. Create a client key under **Client Keys**.
6. Call a `/v1/*` endpoint with that key.

After first sign-in, change the administrator password and remove `bootstrapAdmin` from the configuration. Never rotate `credentialEncryptionKey` after credentials have been stored.

### Account operations


| Provider | Connect or import          | Export                     |
| -------- | -------------------------- | -------------------------- |
| Build    | Device OAuth, JSON/JSONL   | Re-importable account file |
| Web      | Pasted/TXT SSO, JSON/JSONL | Re-importable account file |
| Console  | Pasted/TXT SSO, JSON/JSONL | Re-importable account file |


Imports accept UTF-8 BOM. Bulk quota sync, Build credential renewal, Web→Build/Console conversion, account tools, and cleanup report live progress.

The account list shows the personal Dashboard plan and shared weekly quota. **Sync Dashboard quota** uses the linked Web SSO when available, or the standalone Console SSO, to populate one snapshot for a confirmed merged account and its linked providers. Rows without a current snapshot show **Not synced**. This does not clear legacy data or change routing limits.

Build refresh tokens may rotate when renewed. Do not actively share one Build credential between grok2api, the official CLI, another gateway, or another independent client: one client can consume a token that another client still holds. Authorize each active client separately, or transfer the credential only after the previous client has stopped using it.

Web account tools can accept the terms, set a random birthday corresponding to an age of 20–40, and enable NSFW. Completed steps are recorded and skipped on later runs.

Automatic deletion of old `reauthRequired` accounts is available but disabled by default. Active inference leases and video jobs are protected.

> [!TIP]
> To migrate from the Python version, export Grok Web SSO tokens as TXT and import them under **Grok Web**. Old pool metadata and databases are not compatible.



### Account pool inspection

Set `continuationCheck` to `verify` for observation or `cooldown` for model-specific holds. After restart, enable inspection in runtime settings. Inspection defaults to off. Saved settings take precedence over YAML. Disabling inspection cancels local probes and preserves existing holds.

**Pre-delivery checks** cover Build and Console `grok-4.7` conversations and tool calls through Responses, Chat Completions and Messages. The startup setting `blockZeroReasoning` defaults to off, including in `cooldown` mode. When omitted or set to `false`, the gateway records usage as reported and does not buffer, reject or retry a response solely because its reasoning count is zero. In `cooldown` mode, suspicious tool handoffs still trigger background reviews.

**Conversation continuity** gives an eligible session binding priority. For stateless native Responses calls without a binding, the gateway can match the latest encrypted reasoning item to an account that successfully delivered it to the same client key. Each instance keeps up to 2,048 fingerprint mappings for 15 minutes. They expire on restart. The adapter still verifies ownership independently before forwarding each item.

Route logs report all dropped reasoning items as `filtered_reasoning` and the subset before the last client tool result as `filtered_tool_reasoning`. Turns with filtered history do not count toward account quality reviews. Transport checks and independent probes remain active. User input token counts and the number of earlier tool calls do not determine review eligibility.

**Short replies**  For stateless streams that explicitly request reasoning, the gateway checks text-only replies with no visible reasoning or tool calls. It counts a reply when final usage reports at least 800 output tokens, only 1–16 remain after subtracting reasoning tokens, and completion arrives within 200 ms of the first text. Two distinct replies from the same account on one instance within 15 minutes can trigger a background `short_reasoned_text` review. This check leaves delivery unchanged and skips fully buffered streams.

In `cooldown` mode, a timed-out background review triggered by a client request (`review_timeout`) puts that account's `grok-4.7` route on hold. A recheck is due after 15 minutes. Timeouts do not increase the failure count. The first confirmed wrong answer schedules a recheck after one hour, the second after six hours and subsequent failures after 24 hours. Only a pass releases the hold. Routine inspection timeouts do not trigger this hold.

Set `blockZeroReasoningBurst: true` and restart to check streams that explicitly request reasoning at any effort level. The gateway measures the interval from the first text or client tool call to completion. A complete response that arrives within 1 ms and explicitly reports zero reasoning triggers `zero_reasoning_burst`. Output delivered entirely in the completion event counts as 0 ms. A live reasoning summary, expiry of the window or a prefix larger than 96 KiB releases the stream. This optional check can reject correct short replies. Arrival timing alone cannot establish model generation speed.

Set `blockZeroReasoning: true` and restart to enable strict checks, which take precedence over the burst check. An explicit zero in final usage then triggers `zero_reasoning`, even for valid short answers and correct tool calls. Missing counters, requests with reasoning disabled, internal probes and context compaction are exempt from this check.

This check buffers up to 8 MiB of upstream data in memory and holds text and tool arguments until the terminal event. Native Responses streams can deliver public reasoning summaries before text or tool calls when request quality retries are off. First-token timing includes the first summary sent to the client. If a check fails after a summary has been sent, the gateway sends `response.failed` on that stream and skips automatic retries. Clients may still wait for the final check when no summary is available, an unrecognized event appears, or the request uses Chat Completions or Messages. Exceeding the limit triggers `response_guard_limit`. Streaming requests get SSE comment heartbeats every 15 seconds while held.

**Recovery after a block** applies to complete, undelivered replies. After each zero reasoning block, the gateway prefers an eligible account it has not yet tried for this request on the same provider and model. It allows up to four retries within the remaining routing budget and stops at the first accepted reply.

Tool history can move when all encrypted reasoning items preceded a client tool result, the adapter already filtered them all out, and no other account binding applies. The adapter checks ownership again for each account and preserves tool calls and results. The gateway retries on the current account if it still uses encrypted history, the request references a file, or no unused account is available.

Stored sessions, hosted tools, interrupted responses and buffer overflows skip this recovery. The gateway preserves prior tool results. Earlier actions cannot be undone. Retries may add latency and upstream usage. Blocked attempts are audited separately without charging the client. A final rejection normally returns HTTP 422. After a heartbeat or summary, the HTTP status remains 200 and the error arrives in the protocol's stream.

**Tool calls and task verification** The gateway uses protocol declarations, tool events and explicit client settings to handle tool requests. With `tool_choice: "auto"`, the model can return only text. A tool name in a prompt, a promise to act, an example call in a reply or a request to retry in a tool result cannot by itself trigger a retry, block delivery or initiate an account review. The client or project verifies file changes and test results.

- Responses recognizes compaction through `/responses/compact` or a `compaction_trigger` item in `input`. Requests that ask for a summary through prompt text alone follow ordinary conversation rules.
- Build respects the client session ID for Messages. Replaying prior reasoning also requires matching assistant or tool history. Messages leaves the search `query` empty if the provider omits it.
- Grok Web emulates client tool calls in text. The gateway forwards only complete, standalone calls to declared tools. For streamed XML, it waits for the text to end before dispatching a potential call. Examples in prose or Markdown code blocks pass through as text.

After a stalled stream, the gateway can use the stall record to route a retry with the same input. Appending “continue” has the same effect as adding any other new message.

The scheduler checks eligible Build and Console accounts for `grok-4.7` using generated history and three read-only tool calls. A failed 48-row task triggers a 650-row confirmation after two hours by default, or after 15 minutes if the same failure also showed a drop in metered input. Only two conclusive failures can trigger a proactive hold in cooldown mode. Replaying all three calls and arguments from one completed batch counts as a failure on generated tasks. Missing summaries, timeouts and broken streams do not count as failures.

One pass remains valid for 24 hours by default and consecutive passes for 48 hours. A hold resets the streak. In cooldown mode, ranked requests prefer recent passes for at most the first quarter of the configured interval. Older valid passes still rank above unknown accounts. A pending traffic-triggered review suspends the bonus at the next scan.

In cooldown mode, new shared `grok-4.7` conversations normally prefer recently verified Console accounts until review is due. Existing bindings, explicit provider selection, stored responses and hosted tools retain their routing constraints.

When client traffic is idle, each instance can use one inspection slot to check a Build or Console account with a valid basic pass. The check supplies a simulated Lua module read and grades all 12 arguments of a proposed fix, including the checks supported by the test report. It uses no prior reasoning items and does not measure multi-turn reasoning continuity. It uses the shared daily budget and never executes the tools. By default, results last 24 hours and a wrong answer can be retested after two hours. Timeouts and rate limits leave the previous result intact.

For Responses, Chat Completions and Messages requests, the audit list shows a reasoning count of zero only when the response explicitly reports it. A dash indicates missing data, including older zero counts whose original field presence is unknown. When the upstream omits the count, the Chat and Messages adapters omit the corresponding reasoning breakdown. Token counts alone cannot establish whether an answer or a tool call was correct.

In cooldown mode, new sessions declaring native `apply_patch`, `local_shell` or local `shell` tools prefer accounts that passed the coding check. This preference ignores client-defined function names and descriptions. A wrong answer removes the inspection bonus only for coding requests. It cannot trigger a hold. Accounts without a coding verdict keep their base inspection rank and freshness. Repeated inventory passes give no extra priority on coding requests. For comparable accounts, coding and long tool requests favor higher remaining quota using cached data. Client requests never wait for a coding check.

For native streaming Responses on Build, a metered text-only answer to an explicit function requirement can trigger a separate check even on short prompts or without requested summaries. A `max_output_tokens` termination requires at least 256 visible characters and no tool activity, refusal or mixed output. A truncated answer alone cannot place a model on hold. The generated check requires all three calls to match the exact, unique integer fields in their schemas.

Only the two generated three-tool tasks use final input token bands calibrated by provider and table size. A high-band pass can be sampled again after one hour by default. Two consecutive high-band passes within six hours earn the highest priority for up to two hours. A low-band pass remains healthy and can be sampled after two hours by default. A drop from high to low gets a priority recheck after 15 minutes. Legacy and unrecognized counts keep the ordinary ranking. Client token counts never set the band. The band alone cannot trigger a hold or identify the underlying model.

While regular work is queued, every eighth slot can sample a pass early. Sample slots rotate providers and alternate between confirming first highs and checking the oldest passes. Idle queues can sample independently. Each pass gets at most one early sample, subject to load and the shared daily budget.

When the normal candidate pool includes a healthy account and only free-quota probes are due, ranked tool continuations try the normal pool first. Free-quota probes remain available if the normal pool has no capacity. Other requests and paid quota checks retain their existing order.

The default scheduler samples every 15 seconds. At 0, 1–3, 4–9 and 10+ active client requests it allows up to 5, 3, 1 and 0 concurrent probes respectively. It checks more frequently below 10% healthy coverage, halves concurrency at the 30% reserve target and caps it at one at 50% or a higher configured target.

Active probes consume upstream quota. Instances share a default budget of 1,200 calls per UTC day. A 402 defers checks for that account for at least 24 hours. A 429 pauses inspections across both providers for at least 15 minutes. Both respect longer Retry-After values. Request-triggered checks run independently. Neither these checks nor cooldown recovery consume the proactive budget. Administrators can read the latest snapshot at `GET /api/admin/v1/settings/pool-inspection`.

With inspection enabled, both dedicated and borrowed recovery workers observe the shared pause across restarts. Only one proactive probe can run at a time during the first minute after the pause. In cooldown mode, when fewer than three Console passes are fresh, the first slot prioritizes a long Console recheck during that minute and on scans starting at a multiple of eight probes used. Only accounts already due for sampling qualify. A first wrong answer still requires confirmation. Scheduled recovery follows the same rules for 402 and 429 without advancing the failure stage. After a 429, recovery of that account also waits at least one hour.

Cooldown recovery keeps a dedicated worker. While inspection is enabled, overdue checks can borrow up to four available inspection slots, leaving at least one for routine sampling. Borrowing stops during high load or rate-limit pauses. The inspection page shows the number of unclaimed checks due at the last scan and live local recovery workers.

## Models and routing

Build models are discovered from each account's actual capabilities. Web and Console use built-in catalogs. The **Model Routes** page shows Provider-qualified routes, endpoint capabilities, and supporting-account counts; clients should treat the currently serviceable results from `GET /v1/models` as authoritative.

### Grok Build

Build does not use one global static model list. Account synchronization reads the upstream `/models` endpoint, and different accounts, subscription tiers, or staged rollouts may expose different models. Routing retains these per-account capabilities instead of replacing the global catalog with one account's response.


| Model                                                                        | Type         | Availability                     | Gateway surfaces                                                                                                            |
| ---------------------------------------------------------------------------- | ------------ | -------------------------------- | --------------------------------------------------------------------------------------------------------------------------- |
| Conversation models returned by upstream `/models` (for example, `grok-4.5`) | Conversation | Returned by the selected account | Chat Completions, Responses, Messages, compact, stored responses                                                            |
| `grok-composer-2.5-fast`                                                     | Conversation | Grok Build OAuth accounts        | Chat Completions, Responses, Messages; supplemented from the OAuth session contract when a sparse upstream catalog omits it |
| `grok-imagine-video-1.5`                                                     | Video        | Super/paid Build accounts        | Videos; not assigned to Free or unknown-entitlement accounts                                                                |


Conversation requests are translated to the Build Responses protocol while preserving the tool, reasoning, multi-turn, and prompt-cache compatibility required by Codex and Claude Code. Build currently exposes no image generation or image editing routes.

### Grok Web

Web uses a built-in catalog filtered by account tier; higher tiers inherit lower-tier models.


| Model                     | Type         | Minimum tier                   | Gateway surfaces                        |
| ------------------------- | ------------ | ------------------------------ | --------------------------------------- |
| `grok-chat-fast`          | Conversation | Basic                          | Chat Completions, Responses, Messages   |
| `grok-chat-auto`          | Conversation | Super                          | Chat Completions, Responses, Messages   |
| `grok-chat-expert`        | Conversation | Super                          | Chat Completions, Responses, Messages   |
| `grok-chat-heavy`         | Conversation | Heavy                          | Chat Completions, Responses, Messages   |
| `grok-imagine-image-lite` | Image        | Basic                          | Images Generations                      |
| `grok-imagine-image`      | Image        | Basic                          | Images Generations (`enable_pro=false`) |
| `grok-imagine-image-2.0`  | Image        | Basic                          | Images Generations (`enable_pro=true`)  |
| `grok-imagine-image-edit` | Image Edit   | Basic                          | Images Edits                            |
| `grok-imagine-video`      | Video        | Basic for 720p; Super for 480p | Videos                                  |


Web Imagine generation maps `aspect_ratio` and `n` to the browser protocol. `size` remains an OpenAI-compatible aspect-ratio alias, while generation-only `resolution` and `quality` are ignored on Web routes because the upstream product is selected by the model name rather than by those Console-oriented controls.

### Grok Console

Console uses the catalog built into the current release. Conversation forwarding is stateless, while image, video, and voice use the standard xAI resource APIs.
Console inference goes to `console.x.ai`, while identity and quota sync go to `grok.com`. Both honor the Console account's egress binding.


| Model                                                                         | Type              | Gateway surfaces                                                                                                 |
| ----------------------------------------------------------------------------- | ----------------- | ---------------------------------------------------------------------------------------------------------------- |
| `grok-4.20-0309-non-reasoning`                                                | Conversation      | Chat Completions, Responses, Messages                                                                            |
| `grok-4.20-0309-reasoning`                                                    | Conversation      | Chat Completions, Responses, Messages; the model reasons but the upstream rejects configurable `reasoningEffort` |
| `grok-4.20-multi-agent-0309`                                                  | Conversation      | Chat Completions, Responses, Messages                                                                            |
| `grok-4.5`                                                                    | Conversation      | Chat Completions, Responses, Messages                                                                            |
| `grok-4.7`                                                                    | Conversation      | Chat Completions, Responses, Messages                                                                            |
| `grok-4.3`                                                                    | Conversation      | Chat Completions, Responses, Messages                                                                            |
| `grok-build-0.1`                                                              | Conversation      | Chat Completions, Responses, Messages                                                                            |
| `grok-imagine-image`                                                          | Image, Image Edit | Images Generations, Images Edits                                                                                 |
| `grok-imagine-image-quality`                                                  | Image, Image Edit | Images Generations, Images Edits                                                                                 |
| `grok-imagine-image-2.0`                                                      | Image, Image Edit | Images Generations, Images Edits                                                                                 |
| `grok-imagine-video`                                                          | Video             | Videos                                                                                                           |
| `grok-imagine-video-1.5`                                                      | Video             | Video generation, including Free Console accounts                                                                |
| `grok-voice-latest`, `grok-voice-think-fast-2.0`, `grok-voice-think-fast-1.0` | Voice             | TTS and Realtime WebSocket proxy                                                                                 |
| `grok-stt`                                                                    | Voice             | STT and OpenAI-compatible audio transcriptions                                                                   |


Generation and editing capabilities for the same Console image model are grouped into one logical model row; no separate `-edit` model copy is required.

Public names normally omit the Provider. Internally, routes use `Build/`, `Web/`, or `Console/`; qualified names can pin a request to one source.

Web can be weakly linked one-to-one with matching Build and Console accounts. Links share only an anonymous egress identity and provenance display. They never merge credentials, quota, health, cooldown, concurrency, capabilities, or billing.

### Codex, Claude Code, and prompt caching

Responses and Messages support streaming, tools, reasoning, multi-turn sessions, and compaction. Stable client session signals are preserved for Grok Build prompt-cache affinity. Cache hits still require a compatible upstream account and an unchanged prompt prefix. A still-decryptable `g2a_compact_v1` summary from this gateway instance is expanded even if the session or PromptCacheKey remaps; an invalid prefixed blob is rejected with 400. Other compaction blobs keep their original `encrypted_content` when forwarded as upstream state, and any Build rejection is returned to the client.

Responses and Chat Completions report OpenAI-style total input. Messages reports Anthropic-style uncached input and cache reads separately. Audits retain total and cached input for billing reconciliation.

**Conversation affinity and reasoning replay.** Build and Console prefer the previous eligible account for the same session. Use a stable, unique `prompt_cache_key` per conversation. For matching first messages without a session ID, a new standalone request can select a different account.

The gateway scopes encrypted reasoning to its upstream endpoint and team, falling back to the individual account when no team ID is available. For client-supplied history, each process remembers only the last 32,768 distinct ownership fingerprints. On failover, restart or eviction, the gateway omits unverified encrypted reasoning and preserves ordinary messages, tool calls and tool results. For those unverified items, it drops summaries preceding the last client tool result and retains readable summaries after that result or in histories without tool results. The `reasoning_history_filtered` log reports the omitted summaries and their text size in bytes as `tool_summaries_skipped` and `tool_summary_bytes_skipped`.

Build also skips summaries before the last client tool result when it receives summary-only items or retries after the upstream rejects encrypted reasoning. With replay enabled, Build skips a cached turn if the same `call_id` has a conflicting tool type, name or input. A result alone can still recover a missing call by ID. Build also skips replay when the client already supplied different encrypted reasoning at that position or when repeated assistant text leaves the matching turn ambiguous.

Build caches reasoning for Responses, Chat and Messages only after the upstream completes the turn and the gateway selects the reply for delivery. Withheld answers stay out of the retry history. Setting `routing.reasoningReplayEnabled` to `false` disables both native replay and the Chat and Messages tool reasoning cache. Ownership checks still apply to client-supplied history.

## API

Inference endpoints use a client key:

```http
Authorization: Bearer g2a_xxx_xxx
```


| Method          | Path                                                         | Purpose                              |
| --------------- | ------------------------------------------------------------ | ------------------------------------ |
| `GET`           | `/healthz`, `/readyz`                                        | Liveness and readiness               |
| `GET`           | `/v1/models`                                                 | Serviceable models                   |
| `POST`          | `/v1/responses`                                              | Responses JSON/SSE                   |
| `POST`          | `/v1/responses/compact`                                      | Compact a supported Response session |
| `GET`, `DELETE` | `/v1/responses/{id}`                                         | Read or delete a stored response     |
| `POST`          | `/v1/chat/completions`                                       | Chat Completions JSON/SSE            |
| `POST`          | `/v1/messages`                                               | Anthropic Messages JSON/SSE          |
| `POST`          | `/v1/images/generations`, `/v1/images/edits`                 | Generate or edit images              |
| `POST`, `GET`   | `/v1/videos/*`                                               | Create and inspect video jobs        |
| `POST`          | `/v1/tts`, `/v1/audio/speech`, `/v1/audio/tasks`             | Synthesize speech                    |
| `POST`          | `/v1/stt`, `/v1/audio/transcriptions`                        | Transcribe audio                     |
| `GET`           | `/v1/stt`, `/v1/realtime`                                    | Proxy voice WebSocket sessions       |
| `GET`           | `/v1/media/images/{asset_id}`, `/v1/media/videos/{asset_id}` | Read archived media                  |


Stored responses and compact depend on the selected Provider. The signed-in admin console provides live examples at `/docs`; Swagger is available only when `server.swaggerEnabled: true`.

`/v1/audio/transcriptions` supports `json` (default), `verbose_json`, and `text`. Video edit/extension routes must resolve to Console `grok-imagine-video`; custom public model names remain supported. Monetary billing is applied only when the gateway can reliably measure the official pricing unit: TTS is reserved and settled from its input character count, while REST and streaming STT are settled from the actual audio duration returned by a successful response. Because STT duration is known only after completion, concurrent requests may briefly take a billing-limited key beyond its spend limit. Realtime, video edits/extensions, and custom routes without a recognized official price are currently audited as unpriced; they remain callable and do not consume the spend limit.

Client keys support model allowlists and optional RPM, concurrency, spend, and expiry limits.

```bash
curl http://127.0.0.1:8000/v1/responses \
  -H "Authorization: Bearer g2a_xxx_xxx" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "your-model",
    "input": "Explain quantum tunneling in three sentences.",
    "stream": true
  }'
```



## Egress and Cloudflare

Egress nodes are scoped to Build, Web, Console, or Web assets. The admin console supports:

- HTTP, HTTPS, SOCKS4/4A, SOCKS5/5H, Resin, Trojan, VLESS, Shadowsocks, and VMess
- TCP, WebSocket, and TLS tunnel transports; unsupported variants are rejected during import
- Subscription and text/Base64 import
- Batch probes, filtering, deletion, assignment, and balancing
- Fallback per scope: none, direct, or a fixed node
- Proxy-pool mode without global cooldown after one connection failure
- Immediate recovery probes after fixed-proxy transport failures, with per-node coalescing and bounded waiting for fast retry
- Optional [Egress Quality Guard](./tools/egress-quality-guard/README.md) for active per-node model probes, guarded quarantine, and recovery; enable it with the built-in `quality-guard` Compose profile
- Nodes whose proxy username contains `{account}` are treated as lease-scoped: a passive anomaly temporarily removes only the audited account lease, then recovery pins the probe to that same account and node. An unhealthy probe renews the hold; an expired hold no longer blocks routing if the sidecar is unavailable, so stale guard state cannot strand an account indefinitely. The shared node is never disabled and the rendered proxy identity is never exposed. Ordinary fixed sticky sessions can still be managed as separate nodes

Hysteria and TUIC are not supported yet. FlareSolverr accepts only HTTP/SOCKS proxy URLs, so automatic clearance refresh cannot use a tunnel share URL directly.

To enable the guard, add a `qualityGuard` section to `config.yaml`, then start
the profile. The main service creates and reuses a non-exportable system probe
identity automatically:

```yaml
qualityGuard:
  enabled: true
  model: "grok-4.6"
  # Check reasoning text, summaries or ciphertext against reported usage.
  # Positive reasoning usage alone is insufficient.
  # Retry a completed stream that contains only usage and no response content.
  requestRetry:
    enabled: true
    maxAttempts: 6
    retryBudget: 45s
    holdTimeout: 30s
    minOutputTokens: 8
    lateTextMinOutputTokens: 4
    onExhausted: fail_closed # fail_open | fail_closed
    # Disable on the first confirmed missing-thinking or degraded-speed hit.
    autoDisable: true
    accountCooldown: 12h
    idleAccountCooldown: 15m
```

`requestRetry` runs on the gateway request path independently of the sidecar. Either `enabled` or `autoDisable` turns it on. Both default to off. When text reaches `minOutputTokens` without reasoning evidence, the gateway retries on another account if the request can be replayed safely. If all attempts fail, `onExhausted` selects a `503 quality_degraded` error or a held response with content. A completed usage-only response cannot serve as a fallback.

**Retry budget**  For streams with quality checks enabled, the gateway estimates the next attempt by dividing elapsed request time by the number of attempts made. If the projected total exceeds `retryBudget` (45 seconds by default), the gateway skips further account changes and tool retries on the same account, logs `quality_retry_budget_exhausted`, and applies the existing exhaustion policy. The first attempt always runs. An active stream can finish after the budget expires. Two attempts taking 24 seconds in total leave room for a third at an estimated 12 seconds. A first attempt taking 40 seconds leaves too little time to retry. Set `0s` to disable the estimate. Attempt limits and quality checks still apply.

**Reasoning evidence and timing**  For plain text, the default ciphertext floor is `max(256, reasoning_tokens × 4)` bytes. Usage alone triggers verification at `minOutputTokens` of text or 80 reasoning tokens. Undersized ciphertext also triggers verification without a nonempty reasoning summary or text. The burst check requires a completed response, at least 80 reasoning tokens, and at least `minOutputTokens` of estimated text or output excluding reasoning. A first-to-last text span under 2 seconds triggers verification when ciphertext is the only evidence, or when there is visible reasoning and its share of output is at least 80%. Streams with nonempty reasoning text or a summary can start delivery after 2 seconds of sustained text.

**Plain text with only encrypted reasoning**  The gateway buffers the stream until completion and checks the ciphertext against the final reported reasoning count before delivery. Interim counts, two seconds of text and `holdTimeout` cannot release it. A shortfall follows the usual safe retry policy. Passing streams replay unchanged, so clients may wait longer for the first text. Tool calls and mixed outputs retain their existing delivery rules. If buffered SSE exceeds 4 MiB, the default `fail_closed` policy withholds the attempt. Explicit `fail_open` permits early delivery and continues checking the account.

**Build account verification**  When detected before delivery, these anomalies use the normal safe retry policy. They take the account out of rotation for verification after at least one minute, even with `autoDisable`. The worker selects up to four due accounts each minute. It spends up to two `grok-4.7` requests per account, first checking a randomized arithmetic answer and then checking reasoning evidence, a single `add` call and both arguments. Both requests use the same account, omit user history and execute no tools. Both checks must pass to restore the account. Incorrect answers and failed tool checks use `accountCooldown`. Inconclusive checks normally retry after three minutes, subject to upstream restrictions. See `quality_verification_requested`, `thinking_verification` and `thinking_recovery_restored`. These checks cannot establish model identity or guarantee correctness on other tasks.

**Console cooldowns**  A Console account with a missing-reasoning marker can serve ordinary and account-bound requests when its own cooldown ends. It never enters the Build verification queue. The next successful request clears the expired marker. Disabled accounts remain disabled, and authentication, quota and model restrictions still apply.

With request-path quality checks enabled, short plain-text replies and completed client tool calls on native Responses wait for reasoning evidence or final usage at every active reasoning effort, even when text arrives early. An explicit zero reasoning count and output from `lateTextMinOutputTokens` up to `minOutputTokens` (exclusive, 4–7 tokens by default) trigger at most one safe account retry. The account stays eligible for other requests. If the second reply also qualifies, `fail_closed` returns 503 and `fail_open` permits delivery. Look up the request ID in the `quality_short_response_delivered` application log to see the decision for a delivered short response with a zero reasoning count.

For native Build Responses streams, correlate `responses_output_shape` with `quality_degraded_retry`, `quality_degraded_rejected`, or `quality_retry_delivered` using `request_id`, `account_id`, and `quality_attempt`. First-attempt successes also log the output. An upstream terminal event sets `output_terminal=true` even if the gateway closes the stream before EOF. A null `output_reasoning_tokens` means the count is unavailable. Only a numeric zero indicates an explicit zero.

With request-path quality checks enabled, a Build tool continuation withheld for confirmed zero reasoning triggers `accountCooldown` immediately unless the adapter filtered encrypted reasoning history. This also applies to the last failed attempt. With `autoDisable` enabled, the gateway disables the account instead. A later success or cancellation leaves the penalty in place. By default the gateway stops after three distinct accounts fail or the attempt budget runs out, whichever comes first. Check `quality_continuation_failure` for the count and `quality_degraded_cooldown` for the duration.

**Repeated tool results**  With request quality checks enabled, a replayable streaming Build Responses turn ending in a tool result can be paused for three minutes. This requires an explicit session, zero reasoning or an observation timeout on at least two distinct accounts in one request, and a final rejection for either reason. The client receives `503 quality_degraded` and `Retry-After`. Repeated submissions during the pause consume no accounts and leave the original deadline unchanged. Account penalties remain independent.

The gateway keeps up to 2,048 entries per process, scoped to the client key, upstream model, session and full JSON body. Changing request IDs has no effect. Updated tool results, new input and new sessions can proceed immediately. Look for `quality_continuation_pause_started` on rejection and `quality_continuation_paused` on local refusal. Entries expire on restart and are local to each replica.

`tool_checks` compares upstream function calls with the declarations sent to Build before compatibility conversion. The new fields omit tool names, arguments, call IDs, and results.

- Within a request, matching nonzero `batch_group` values identify equal ordered batches of function names and JSON arguments. Comparison ignores call IDs, formatting, and object key order but preserves number spelling. A zero or missing group means no comparison. `repeated_history_calls` counts calls that already have a result in the request history.
- `invalid_arguments` counts arguments that could not be parsed as JSON objects. `undeclared` counts undeclared functions. `schemas_checked` counts calls checked for top-level required and extra fields, simple types, and scalar enum or constant constraints. `partial=true` signals incomplete call data. `request_inspected=false` means the request could not be compared.
- `last_result_matches` counts how many of the `last_result_compared` top-level numbers and single-token strings appear as separate tokens in the latest function result. Coincidences are possible, and a computed value may never appear in the result. These diagnostics do not affect delivery, retries, or account cooldowns.

The Account Maintenance switch controls `autoDisable`. When enabled, it disables an account on the first confirmed missing-thinking or degraded-speed hit. Replies with reasoning evidence are exempt from speed penalties. Context compaction is exempt from both penalties. Image and video operations and forced egress probes bypass the request guard. Account-bound follow-ups and requests with hosted tools cannot switch accounts for a quality retry. Grok TUI tool turns check explicit zero reasoning at every reasoning effort.

```bash
docker compose --profile quality-guard up -d --build
```

Existing preview deployments that still contain `clientKeyID` can upgrade
directly. The field is accepted for compatibility but ignored and can be
removed; any manually created probe key is intentionally left untouched.

After changing this configuration, run `docker compose --profile quality-guard restart grok2api egress-quality-guard` to reload the base settings; policy edits made in the admin page still hot-reload.

The normal `docker compose up -d` command does not start the guard or generate
probe traffic. The sidecar receives a narrowly scoped internal credential from
the main service and never stores or uses the administrator password. See the
linked guide before enabling automatic quarantine.

Resin usernames can contain `{account}`:

```text
socks5h://Default.{account}:RESIN_PROXY_TOKEN@resin:2260
```

The placeholder becomes a stable anonymous identity. Linked Web, Build, and Console accounts can share it; raw tokens and email addresses are not used.

For managed Web/Console Cloudflare Clearance:

```bash
docker compose --profile flaresolverr up -d
```

Then use `http://flaresolverr:8191` under **Runtime Settings → Media & Network → Clearance** and select one of the managed modes:

- `FlareSolverr` proactively refreshes stale fixed-egress Clearance on the configured schedule.
- `On demand` keeps the last successful Clearance regardless of age and solves again only after an upstream rejection explicitly invalidates it. Scheduled refresh does not launch a browser in this mode.

`Manual` never invokes FlareSolverr. The on-demand mode can make the first request without a managed Clearance; if Cloudflare rejects it, the next lease performs one deduplicated solve.

Web, Console, manual refreshes and scheduled maintenance share one browser slot. Gateway replicas using the same Redis runtime share that slot as well. While it is occupied, other bindings can serve a usable cached result. Inference requests that need a new browser receive HTTP 503. A failed browser refresh backs off for 30 seconds. If the connection ends before the gateway can confirm completion, the slot stays reserved until the original refresh timeout plus 30 seconds.

If disk I/O stalls, switch to **Manual** to stop new browser work. FlareSolverr still owns tasks already in progress. The optional Compose service limits the container to one CPU and 256 processes or threads. For a separately deployed FlareSolverr, apply those limits in its own Compose service and redeploy it.

The egress layer retries only connection failures known to occur before request submission. It does not replay submitted generation requests, authentication failures, exhausted quotas, or upstream rate limits.

When a fixed proxy enters cooldown after a transport failure, grok2api starts an independent connectivity probe immediately. Concurrent failures share one probe. A later request bound to that node waits for at most five seconds, reloads persisted node state after a healthy probe, and continues without waiting for the full cooldown. An unhealthy probe preserves the cooldown. Proxy-pool leases use fresh tunnels, so one rotating exit failure never cools the whole pool. See [Immediate egress failure probe and bounded retry](./backend/internal/infra/egress/FAILURE_RETRY.md) for the design and safety invariants.

## Configuration and deployment

`config.yaml` contains startup settings; Provider and operational settings are managed in the admin console and hot-reload unless marked otherwise.

**Retry a text-only Build reply when another function is needed**

Enable `qualityGuard.requestRetry.enabled` and use a reasoning model. This option works independently of the history experiment. Include these fields on a streaming `POST /v1/responses` turn only when the client knows that more work requires a function call. Omit the retry marker on turns that can finish with text.

```json
{
  "stream": true,
  "store": false,
  "tool_choice": "auto",
  "client_metadata": { "grok2api_tool_retry": "auto" }
}
```

Declare only client functions in `tools` and send the full history in `input`, ending with matched `function_call_output` items. Server-managed conversations and hosted tools are excluded. The gateway skips search tool injection on eligible requests.

| `client_metadata.grok2api_tool_retry` | Handling a text-only reply |
| --- | --- |
| Omitted or unknown | Disabled. Setting the top-level `tool_choice` to `"auto"` alone leaves this retry disabled. |
| `"auto"` | Retry once with the original request body and tool choice. |
| `"required"` | Change `tool_choice` to `"required"` for the retry only. |

When the first reply completes before delivery with positive reasoning usage and one assistant text message, the gateway can spend one remaining attempt on the same account and session. It uses a fresh idempotency key and omits the withheld text from the retry. A tool event, a protocol-level refusal or expiry of `holdTimeout` prevents this retry. The gateway records the first reply's usage under `tool_choice_retry` and logs the mode as `retry_tool_choice`.

Waiting for completion can delay streaming. A retry consumes additional tokens. The gateway checks protocol events, so refusals, completion claims and simulated calls written as ordinary prose can all count as text. The second reply may still contain prose, stale calls or incorrect arguments. Check pending work, call IDs and arguments before executing any native call.

| Deployment         | Database   | Runtime store | Media                       |
| ------------------ | ---------- | ------------- | --------------------------- |
| Single instance    | SQLite     | Memory        | Local directory             |
| Multiple instances | PostgreSQL | Redis         | Shared read/write directory |


Multi-instance deployments require a unique `deployment.instanceID` per replica, one shared `clusterID`, and `sharedMedia: true` only after the media directory is shared correctly.

PostgreSQL credentials can be injected without storing them in `config.yaml`:

```bash
GROK2API_DATABASE_URL='postgresql://user:password@host:5432/grok2api?sslmode=require' docker compose up -d
```

A non-empty `GROK2API_DATABASE_URL` overrides `database.postgres.dsn` and automatically selects the `postgres` driver. An empty value is ignored. Supported URL schemes are `postgres://` and `postgresql://`; SQLAlchemy's `postgresql+asyncpg://` form is rejected with a migration hint. The application does not implicitly read the generic `DATABASE_URL`; platforms that provide it can map it explicitly with `GROK2API_DATABASE_URL: "${DATABASE_URL}"`. Database configuration precedence is built-in defaults, `config.yaml`, then `GROK2API_DATABASE_URL`. The current CLI has no database override.

### Client IPs behind a reverse proxy

Request audits record the normalized client IPv4 or IPv6 address. Direct deployments need no extra configuration. Behind Nginx or another reverse proxy, configure both sides:

1. Forward the standard client IP headers from the proxy:

```nginx
location / {
    proxy_pass http://127.0.0.1:8000;

    proxy_set_header Host $host;
    proxy_set_header X-Real-IP $remote_addr;
    proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
    proxy_set_header X-Forwarded-Proto $scheme;
}
```

1. Trust only the proxy address or its isolated network in `config.yaml`:

```yaml
server:
  trustedProxies:
    - "127.0.0.1"
```

With Docker, the peer seen by grok2api may be the bridge gateway or another container rather than `127.0.0.1`. Inspect the Compose network before configuring it:

```bash
docker network inspect grok2api_default \
  --format '{{(index .IPAM.Config 0).Subnet}}'
```

For example, an isolated network reported as `172.20.0.0/16` can be configured as a trusted proxy CIDR. Never use `0.0.0.0/0` or `::/0`; grok2api rejects unrestricted trusted-proxy ranges. Without `trustedProxies`, forwarded headers are ignored and audits contain the direct TCP peer address, preventing clients from spoofing `X-Forwarded-For`.

If Cloudflare is in front of Nginx, configure Nginx's real-IP module with `CF-Connecting-IP` and Cloudflare's official proxy ranges first. Do not trust `CF-Connecting-IP` from arbitrary peers. Restart grok2api after changing `server.trustedProxies`; reload Nginx after changing its configuration.

Important optional settings:

- `audit.ledgerMode`: `observe` reports ledger faults; `enforce` can pause new inference to protect billing integrity.
- `routing.accountIsolatedConnections`: partitions outbound TCP/HTTP pools by account for external L4 or connection-hash load balancers. It is off by default because it increases connections, TLS handshakes, memory, and file-descriptor usage.
- `routing.segmentedSelectorEnabled`: enabled by default for pools with at least 3,000 eligible accounts; bounds dynamic concurrency reads while retaining quota/tier priorities, sticky sessions, full-planner fallback, and atomic guards.
- `routing.autoAssignMaxNodeShare` / `routing.autoAssignMaxMigrationShare`: optional large-pool guards. `0` (default) keeps the historical unbounded first-pass evacuation and the existing 200-move ceiling for capacity/rebalance repair. Set `0.05`–`1` only when a quarantined node would otherwise dump thousands of auto accounts onto the last healthy exits. `GROK2API_AUTO_ASSIGN_MAX_NODE_SHARE` and `GROK2API_AUTO_ASSIGN_MAX_MIGRATION_SHARE` override the YAML when set.
- Build response-header timeout and exact-match 403 invalidation rules are hot-reloadable.
- **Sync latest version** fills in this gateway release's verified [Unified Grok Build CLI](https://docs.grok.com/build/whats-new) version and User-Agent. Save to apply them; upgrading the gateway does not overwrite existing settings.



## Production checklist

- Use HTTPS and enable `auth.secureCookies`.
- Keep Swagger disabled on public deployments.
- Use strong, backed-up secrets; never commit credentials, cookies, exports, or databases.
- Back up `config.yaml`, the database, and media storage.
- Use PostgreSQL, Redis, and shared media for multiple instances.
- Put a reverse proxy and access controls in front of public deployments.



## Development

```bash
cd backend
go test ./...
go test -race ./...
go vet ./...
go build ./cmd/grok2api
```

```bash
cd frontend
pnpm install --frozen-lockfile
pnpm lint
pnpm build
```

Regenerate Swagger after changing public API annotations:

```bash
make swagger
```



## Documentation

- [简体中文 README](./README.zh-CN.md)
- [Backend guide](./backend/README.md)
- [Frontend guide](./frontend/README.md)
