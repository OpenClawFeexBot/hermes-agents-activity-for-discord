# Hermes Agents Activity for Discord

A Hermes gateway plugin and an unpacked Chrome extension show activity beside Discord web thread links. They leave Discord's mention badges and typing indicators alone.

| Badge | What it tells you |
| --- | --- |
| Main | At least one observed route has a running main turn. On older Hermes this is inferred from the first model call and turn-end hooks. |
| W | Individual live subagents, not delegation batches. Without the Hermes activity reader this is `W ?`, since child hooks include queued and finishing work. |
| P | Running background processes owned by the conversation. A process can outlive its parent turn. This is not an OS-wide count. |
| Input | An observed human-input request is still pending. |

`?` is not zero. A missing row means no activity to display from this profile's observations, not proof that the thread is idle. The plugin cannot reconstruct missed hooks after startup. A disconnected extension marks previously known rows `Unavailable` until it receives a replacement snapshot.

## Install

Use Chrome 116+ and a Hermes gateway profile with Discord and the API Server adapter in the **same process**. The API Server needs its own strong `API_SERVER_KEY`; never enter that key or a Discord bot token into Chrome.

1. Clone this repository. In `chrome://extensions`, turn on **Developer mode**, choose **Load unpacked**, and select `extension/app` in the checkout. Copy the extension ID shown on its card.
2. Install the `plugin/` subdirectory into the intended Hermes profile. The extension, tests and setup instructions stay in the checkout:

   ```sh
   hermes plugins install LuisMunozVillarreal/hermes-agents-activity-for-discord/plugin --enable
   ```

   This command is for the default branch after merge. To test [PR #1](https://github.com/LuisMunozVillarreal/hermes-agents-activity-for-discord/pull/1) before then, use the pinned fork command in its description. Load `extension/app` from the same commit.
3. Generate a separate random read token and set it as `DISCORD_ACTIVITY_TOKEN` in the gateway profile's secret environment. Add `chrome-extension://EXTENSION_ID` to the API Server's `API_SERVER_CORS_ORIGINS` (comma-separated). In the profile's `config.yaml`, also add it to the plugin's allowlist, preserving existing settings:

   ```yaml
   plugins:
     entries:
       hermes-agents-activity-for-discord:
         settings:
           allowed_origins:
             - "chrome-extension://EXTENSION_ID"
   ```

   Replace `EXTENSION_ID` in **both** places. Use the exact origin, without a wildcard or trailing slash. The API Server can reject the handshake before the plugin sees it. The route is mounted at gateway startup; configuration changes need a new gateway start to take effect.
4. In the extension's **Options**, save the endpoint and the same read token. On the same machine at the default port, use `ws://127.0.0.1:8642/plugins/hermes-agents-activity-for-discord/v1/ws`. For remote access, use `wss://` through a trusted TLS endpoint that forwards WebSocket upgrades. Then open or reload Discord web. The extension sends the token in the first socket message, never in the URL. It stores the token locally in the extension profile; **Clear settings** removes it.

## Compatibility and tests

The plugin discovers Discord thread routes and pending input via hooks. For each observed session key it prefers `ctx.session_activity_counts(session_key=key)`. This reads `main` (0 or 1), `workers` and `processes` for the current authorized conversation, including between turns. A `None` field stays unknown. If the route itself returns `None` (unknown, unauthorized or unsupported), it contributes nothing, including hook data. The plugin does not retry that read through a process tool. Snapshots are sampled off the server loop, not an event-by-event history.

Two configurations were tested with Python 3.14.9 and aiohttp 3.14.5:

- **Reader:** a local Hermes patch on [base `a789234d31af`](https://github.com/NousResearch/hermes-agent/tree/a789234d31af86de37fed4466cbcc6774ba0415b). The base alone does not contain the reader. The patch is a separate dependency, not part of this app or a claimed released version.
- **Legacy:** Hermes `v0.23.1+6456.g5cecb84`. Main and input use paired hooks; workers stay unknown. Processes use `gateway.session_context.scoped_session_key` and the public `process_manage list` tool; missing, malformed, cross-session or stale samples are unknown. Neither production path imports a private registry.

From the repository root, using the Hermes Python environment for the native fixture:

```sh
python -m unittest discover -s tests -v
node --test extension/tests/wire.test.mjs
python extension/package.py && python extension/tests/artifact.py
node extension/tests/browser.cjs
```

For the reader test, use the patched Hermes checkout's Python with its test dependencies installed, set `PYTHONPATH` to that checkout (the fixture uses its gateway test helpers), and set `HERMES_ACTIVITY_TEST_MODE=reader`. Set the mode to `legacy` to require the fallback on an older runtime. The authenticated reader fixture gates two child threads in one batch and keeps a real subprocess alive past the parent turn. Without Hermes or a required mode, the Python suite needs aiohttp and skips the native fixture. The browser fixture uses `playwright-core` and its matching Chromium, not a signed-in Discord profile. See [extension setup and test details](extension/README.md).

[GPL-3.0-only](LICENSE).
