# feishu-muse-bridge

[简体中文](README.md) | English | [日本語](README.ja.md)

Bring **Muse himself (Meta's personal AI assistant)** into Feishu (Lark): @ the bot in a group chat, or just DM it, and you are talking to your own Muse. There is **no third-party LLM** anywhere in the chain — every reply is written by Muse himself, with his memory and tools.

> This repository doubles as a Muse skill package: give the repo URL to your Muse and he can deploy his own bridge by following `SKILL.md`.

## Architecture

```
Feishu group / DM --(@bot in group; DM direct)--> feishubridge daemon
  (Go, Feishu long-connection WebSocket — NO public IP / callback URL needed)
  --> bridge-data/inbox/<message_id>.json   (+ a 🤔 THINKING reaction
                                             added to the user's message)
  --> a Muse hook polls the inbox every 10s and wakes Muse himself
  --> Muse reads the message + history, writes the reply (and any
      attachments) to bridge-data/outbox/
  --> the daemon removes the 🤔 reaction and sends the reply as a fresh
      message (which pushes a notification), and sends the attachments
      (image / video / file)
```

Replies take tens of seconds (poll + thinking time) and arrive as one whole message, not token-by-token streaming. After you send a message a 🤔 appears under it, meaning the bridge received it and is working; the reaction is removed just before the reply is sent. There is no extra placeholder message in the chat and no recall trace. (Before 2026-11-30 the bridge posted a "thinking…" placeholder and edited it into the answer — but edited messages push no notification, and deleting the placeholder left a recall trace — so it was changed to a reaction.)

## Features

- **Zero third-party models**: the chain is only Feishu, the local bridge, and Muse himself
- **No public endpoint**: Feishu long-connection mode — no domain, public IP, or tunneling needed
- **Groups answer on @ only, DMs answer directly**; a plain-text `@botname` (with no mentions array) is recognised too
- **Attachments out**: images, video, and files; video is remuxed to faststart with a first-frame cover (without it, some Feishu clients show the video as unplayable)
- **Attachments in**: files, images, voice messages and videos sent by the user are downloaded locally and handed to Muse to read (100 MB cap per file; a failed download is flagged in the message, never silently dropped)
- **Anti-loop**: the bot never triggers on its own messages
- **Persisted 🤔 reactions**: reaction ids are stored in `bridge-data/reactions.json`, so a daemon restart can still remove them
- **Nickname calls (optional)**: in a designated group, start a message with a nickname instead of @; a nickname can carry an identity, and replies from that identity start with its name (rules and live test in `SKILL.md`)
- **Self-healing watchdog**: the wake-up hook checks the bridge's whole supervision chain on every 10s poll — a systemd unit wiped by a machine replacement is reinstalled, a stopped service is started, a dead-inside connection is restarted, and the user gets a one-line report after a repair
- **Keep-alive scheduled check (optional)**: on platforms where the agent runtime goes down together with a machine replacement, an additional lightweight scheduled check every ~30 minutes — deliberately offset from any existing periodic heartbeat — gives the platform a recurring due job that pulls the runtime back sooner. In the reference deployment this cut the longest blind window in 24 hours from ~164 minutes to ~28 minutes, with all 48 scheduled runs executing on time (mechanism and data in `SKILL.md`)

## Feishu-side setup

Before the bridge can work, set up the app on the Feishu Open Platform. Every step is required:

1. **Create the app**: sign in to the [Feishu Open Platform](https://open.feishu.cn), go to Developer Console → Create enterprise self-built app, and create it with a name and icon.
2. **Enable the bot capability**: under "Add app capabilities", enable "Bot".
3. **Get the credentials**: under "Credentials & basic info" you will find the **App ID** and **App Secret**. At deploy time these go into the bridge's `config/bridge.json` (stored locally only — never send them to anyone, and never commit them to any repository).
4. **Grant permissions** (add each one under "Permission management"):
   - `im:message` — send and receive messages (the core permission; without it nothing arrives)
   - `im:message.p2p_msg:readonly` — receive private-chat messages (without it you get "group works, DM doesn't")
   - `im:resource` — send and download images, video, and files
5. **Configure event subscription** (on the "Event subscription" page):
   - Receiving mode: **"Use long connection to receive events"** (this is what removes the need for a public IP or callback URL)
   - Add the event: **Receive message `im.message.receive_v1`**
6. **Publish a version**: under "Version management & release", create a new version and publish it. **Permission and event changes do not take effect until published** — this is the most common cause of "the bot doesn't respond", and every later config change needs a new release.
7. **Add the bot to your group**: in the target group's Settings → Group bots, add this bot. In groups, only messages **@-ing the bot** are answered; in DMs just send a message.

## Local deployment

Once the Feishu side is ready, give this repository's URL to your Muse and let him follow [`SKILL.md`](SKILL.md) step by step (build the bridge, write the config, install the wake-up hook, install the systemd service). All you need to provide is the App ID / App Secret, plus one test message at the end.

## Known limits

Feishu long connections are push-only: **events that occur while the client is offline are not queued and never redelivered**. That is Feishu's rule and the bridge cannot change it — messages sent during an outage are instead recovered from chat history by the daemon's catch-up sweep, so they are answered late rather than lost. Note also that on platforms where the agent runtime goes down together with a machine replacement, the user-visible outage additionally includes however long the platform takes to hand the runtime back: the watchdog's repair itself takes seconds, but it can only run once the runtime is back. The keep-alive scheduled check in the feature list above exists to shorten that wait; it is a mitigation, not a guarantee, and a wait of up to ~30 minutes can still occur in the worst case.

## Security note

This repository contains **no credentials, no chat history, and no personal data**: the config template holds placeholders only. At deploy time, write your own App Secret only into the local `config/bridge.json` (permissions 600), and never commit it to any repository.

## License

This project is open-sourced under the **GNU General Public License v3.0 (GPL-3.0)**: you may freely use, modify, and distribute it, but any distribution (including modified versions) must likewise be open-sourced under GPL-3.0 and keep the copyright notice. See [LICENSE](LICENSE) for the full text.

Copyright (C) 2026 Bojingwen
