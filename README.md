# kastrup

<img src="img/kastrup.svg" align="right" width="150">

**The fast unified messaging hub. Written in Rust.**

![Rust](https://img.shields.io/badge/language-Rust-f74c00) ![License](https://img.shields.io/badge/license-Unlicense-green) ![Platform](https://img.shields.io/badge/platform-Linux%20%7C%20macOS-blue) ![Stay Amazing](https://img.shields.io/badge/Stay-Amazing-important)

Unified terminal messaging client. All your email, chat, and feeds in one TUI. Built on [Crust](https://github.com/isene/crust). Feature clone of [Heathrow](https://github.com/isene/Heathrow) rewritten in Rust for speed and single-binary distribution.

## Screenshot

![Screenshot](img/screenshot.png)

*Unified messaging: threaded RSS feeds (shown), mail, chat, and Workspace in one inbox.*

## Features

- **Multi-source messaging**: Maildir email, RSS/Atom feeds, WeeChat/IRC, Messenger, Instagram
- **4-pane TUI**: source/message list, message content, info bar, and status bar
- **Threading**: flat, threaded, and folder-grouped message views
- **Background sync**: automatic polling with configurable intervals per source
- **Compose/Reply/Forward**: full email composition with editor integration
- **Send later**: `S` in the send review parks the message until its time (`08:00`, `tomorrow 09:00`, `+2h`, `2026-07-28 08:00`). Works for every channel, not just email; scheduled messages sit in the `+` picker where they can be cancelled or edited
- **Snooze**: `h` hides a message until a time you type, in the same forms as send later. It comes back unread when the time is up. `b` lists what is hidden, and `h` there brings a message back at once. Nothing runs while it waits: the idle loop compares one number.
- **Unsubscribe**: `O` opts out of a mailing list the way the mail asks for in its `List-Unsubscribe` header. That is one request where the list offers one click. Else it opens the list's web page, or starts a mail you send yourself. It always asks first.
- **Inline images**: Kitty protocol image display (V key)
- **Folder browser**: hierarchical Maildir folder navigation (B key)
- **Search**: substring and notmuch full-text search
- **Claude integration**: `I` = one-shot `claude -p` ask (response in right pane), `Ctrl+A` = full Claude session; `c` = AI assistant menu (draft / summarize / translate / ask + plugins)
- **AI triage** (z key): Claude reads the current message, optionally takes a free-text hint, and emits a JSON action plan (calendar events to [Tock](https://github.com/isene/tock) / todos to a [hyperlist](https://github.com/isene/hyperlist) at `~/.tasks/todo.hl`). Multi-pick preview before commit; rolling history via `:triage`
- **Address book**: contact storage and lookup (@ key)
- **Labels and tagging**: multi-select tagging, label management
- **Customizable themes**: full 256-color theme editor with presets
- **Per-view settings**: independent sort, thread mode, and section order per view
- **SQLite database**: messages and metadata at `~/.kastrup/kastrup.db`
- **New build notice**: once a new build replaces the program, the version in the status bar turns orange and reads "is old: restart"
- **Deleted chat messages stay**: a chat message its sender took back stays in the list, grey with a `✗`
- **Attachments** decoded by [fe2o3-mail](https://github.com/isene/mail), the same walk the phone uses
- **Read state shared with the phone**: mail marked read here shows read in the [nomad mail app](https://github.com/isene/nomad/tree/master/apps/mail), and an explicit *Mark READ* there reaches back. See [Read state](#read-state-shared-with-the-phone)
- **Read state passed to an indexer**: with a `token_file` in the `push:` block, mail and chats read here are marked read in the indexer too (Corporate Intelligence, or anything with its `/api/items/seen` route). Reads made while it is down wait in the database until it answers

## Install

Download the prebuilt binary from [Releases](https://github.com/isene/kastrup/releases), or build from source:

```bash
cargo build --release
cp target/release/kastrup ~/.local/bin/
```

## Reading a message from outside kastrup

`messages.content` holds the raw MIME body, so reading it means walking
the parts and decoding transfer encoding and charset. `content_text`
holds the same body already decoded, written at ingest:

```sql
SELECT content_text FROM messages WHERE id = 7964481;
SELECT id, subject FROM messages WHERE content_text LIKE '%invoice%';
```

That second query is the point. Against `content` it finds almost
nothing, because most bodies arrive base64'd.

`content` stays as it is — attachment extraction needs the raw parts.
Messages that predate the column are filled by `kastrup --backfill-text`,
which is a one-off; new mail is decoded as it arrives.

## Opening one message

```bash
kastrup 7957849
kastrup kastrup:7957849
```

Both forms work, because `kastrup:7957849` is how an id gets copied out
of a note or a chat and a bare number is what is left after trimming it.
The message opens on its own, as a one-line list with the body beside
it; `Esc` clears that back to the view you were in. An archived message
opens too — asking for a message by number is asking for that message.

Inside kastrup, `#` does the same thing and takes the same two forms —
the other end of `y`, which copies the id of the message under the
cursor.

## News feeds from a browser

```bash
kastrup --add-feed https://example.org/feed.xml "Example blog"
```

The feed joins the RSS feeds kastrup reads, under that name, and its
items come in the next time kastrup looks at the feeds. It needs no
terminal and works while kastrup runs. In [scroll](https://github.com/isene/scroll),
`F` does this for the page on screen.

## Mail links from a browser

```bash
kastrup 'mailto:alice@example.com?subject=Hello'           # compose now, in this terminal
kastrup --draft 'mailto:alice@example.com?subject=Hello'   # queue a draft and leave
```

The first opens kastrup with the message ready to write. The second
needs no terminal: it writes a draft that `+` finds in the kastrup you
already have open, from your default identity and with its signature.
A window browser hands its mail links over this way; [gaze](https://github.com/isene/gaze)
does it out of the box. The address, Cc, Bcc, subject and text of the
link are used. Any other header the link asks for is left out.

## Key Bindings

### Navigation
| Key | Action |
|-----|--------|
| j/k, Down/Up | Move cursor |
| h, Left | Collapse current thread (threaded view) |
| Space | Toggle thread collapse |
| Home / End | First / last message |
| PgDn / PgUp | Page down / up |
| Enter | Open message (or expand section in threaded view) |
| n / p | Next / previous unread |
| J | Jump to date |
| G | Cycle view mode (flat / threaded / folder) |

### Views
| Key | Action |
|-----|--------|
| A | All messages |
| N | New (unread) |
| Ctrl-S | Sources management |
| 0-9 | Custom views |
| F | Favorites browser |
| L | Load more messages |
| Ctrl-R | Refresh the view and fetch every source now |
| Ctrl-F | Edit filter |
| K | Kill (close) view |

### Message Operations
| Key | Action |
|-----|--------|
| R | Toggle read / unread |
| M | Mark all as read |
| `*` / `-` | Toggle star |
| t / T | Tag message / tag all |
| Ctrl-T | Tag by regex |
| d | Mark for deletion |
| `<` | Purge deleted |
| u / U | Mark unseen |
| h | Hide until a time you type (snooze); on hidden mail: bring it back |
| b | List the hidden mail; the date shows the day each comes back |
| O | Opt out: unsubscribe from the mailing list (asks first) |
| Shift-Space | Mark browsed as read |

### Compose & Reply
| Key | Action |
|-----|--------|
| r | Reply |
| e | Reply in editor |
| g | Reply-all |
| f | Forward (then `i` inline / `a` attach) |
| + | Compose new (lists postponed + scheduled drafts; `q` backs out). `[3]` at the end of the top line says three wait |
| | A send that failed stays in `+` as "✗ not sent", and the top line says so in red until it is sent or deleted. Esc on the send screen keeps a recalled draft |
| | A draft file you already answered by hand shows "(stale: you answered 09:12)". Kastrup checks for your newer message in its thread each time `+` opens |
| E | Edit draft |
| S | In the send review: schedule instead of sending now |

### Attachments & External
| Key | Action |
|-----|--------|
| v | View / save attachments (`p`/`P` open / save office docs as PDF) |
| V | Toggle inline image |
| D | Download images to disk |
| x | Open in external app |
| X | Open HTML in browser |

### Search & AI
| Key | Action |
|-----|--------|
| / | Search messages (notmuch + DB substring fallback). The results keep read, star and deletes current; new mail joins them on the next search |
| `\|` | Find a word or phrase in the message on the right: every hit is lit, the pane moves to the first |
| `,` / `;` | Next / previous hit of that find; past the last it starts over. Esc ends the find |
| `#` | Go to a message by id — `kastrup:7957849` or `7957849` |
| **S** | **`:search`** — natural-language query → claude translates to a `Filters` JSON spec → applied to the message list |
| @ | Address book |
| l | Label message |
| s | File / save message |
| `+` | Add to favorites |
| **I** | **`:claude PROMPT`** — one-shot: pipe message + custom prompt to `claude -p`, response shown in the right pane |
| **Ctrl+A** | **`:chat`** — full session: suspend kastrup, open interactive `claude` with the current message snapshot as context |
| c | AI assistant menu (draft / summarize / translate / ask + plugins). On a section header: give it a name of its own; an empty name gives its own back |
| C | Full Claude session (alias of Ctrl+A) |
| **`:`** | **Colon prompt** — type any verb explicitly: `:claude PROMPT`, `:search QUERY`, `:chat`, `:triage`, `:q`/`:quit` |
| Esc | Clear sticky search, return to current view |
| **z** | **AI triage** — Claude reads the current message (+ optional hint) and proposes calendar events / hyperlist todos; multi-pick preview before committing to `~/.tock/incoming/` and `~/.tasks/todo.hl` |
| Z | Open in Tock (regex date capture → calendar event). On an invite, with `invite_accept: <command>` in the config, it asks: a accepts (the command gets the UID as its last word), t sends to Tock |
| **`:triage`** | Show the most recent 20 triage decisions from `~/.kastrup/triage.log` |

### UI
| Key | Action |
|-----|--------|
| o | Cycle sort order |
| i | Invert sort (in a folders view: the messages inside each channel run oldest to newest, so `n` reads a chat in order) |
| w / W | Cycle pane width forward / back |
| H | Set top-bar (view) colour |
| B | Folder browser |
| Ctrl-B | Cycle border style |
| P | Preferences |
| y / Y | Copy message ID (on a channel or folder header: `kastrup:<type>#<name>`) / copy right pane content |
| Ctrl-L | Force redraw |
| ? | Help (press again for extended help) |
| q | Quit |

## Configuration

Config file: `~/.kastrup/kastruprc`

On first run, Kastrup creates the database and guides you through initial setup (default email, editor).

### Read state shared with the phone

Set a folder Syncthing carries to the phone and mail read here shows read
there:

```yaml
ui:
  read_sync_dir: ~/.kastrup/sync # empty (the default) disables it entirely
  read_sync_days: 60             # must cover the phone's own window
```

Each device writes one `mail-read-<device>.json` and reads them all, keyed
by RFC822 `Message-ID`, so Syncthing never has two writers to leave a
`.sync-conflict-` copy of. Newest timestamp wins, and the merge is
[fe2o3-mail](https://github.com/isene/mail), shared with the phone so
neither end can invent its own answer.

The rule is asymmetric, and it falls out of what each side *writes*:

| Event | Effect |
|---|---|
| Read here | Read on the phone |
| Deleted here | Read on the phone |
| Anything on the phone | Stays on the phone |

Deleting travels because deleting is the strongest "done with this" there
is, and the phone reads the IMAP inbox directly — it never sees the
delete, so without this the message sits there as new for ever.

The arrow points one way. A phone writes no read state into the folder:
it reads what this laptop publishes and keeps its own marks in its own
prefs, so clearing a phone's list can never cost you mail here. kastrup
still merges every `mail-read-*.json` it finds, so a second authoritative
machine would work; it is the phones that stay quiet.

Idle cost is one atomic load plus a few `stat()`s once a minute, on a wake
the main loop makes anyway. The database is queried only when a mark
has actually moved on one side.

### Views shared with the phone

kastrup also writes `mail-views-<device>.json` in the same folder: the
views keyed 1 to 9 and 0, each with its name, colour and rules, and the
Message-IDs of the recent mail each one takes. The phone's gluon files
its mail under the same views, in the same colours. It reads the rules
itself for chats and feeds, since the two sides give a relayed chat
different ids.

The file is rebuilt when a view changes or new mail lands, and written
only when its content changed.

While kastrup runs, it also writes `awake-<host>`, the time as a Unix
number, at most every ten minutes. When the file is more than 25 minutes
old, the phone takes the laptop to be asleep. A newer mail that no view's
rules take then goes in the first view, so it still gets a notice. The
cost is one small write and one Syncthing transfer every ten minutes.

The same file names the save folders (`s1`, `s2`, …) by the short names
the `s` hint shows. The phone's Save writes `mail-save-<device>.txt`, a
Message-ID, the key and a time per line, and kastrup files each mail as
`s` would. A mail already in its folder is left alone. Mail deleted here
goes to the phone in `mail-delete-<host>.txt`, one Message-ID per line,
and the phone takes it off its list.

Sent mail goes both ways through `sent/` in the same folder. Each side
writes a copy of what it sends as `<device>_<time>.eml`, in the drafts'
plain format, and removes its own past the window. kastrup files the
phone's copies in its Sent maildir, marks the mail they answer as
answered, and renames them `….eml.filed`. The phone lists both in Sent.
The cost is one more `stat()` per idle tick, of `sent/`.

### Drafts sent from the phone

Make the drafts drop folder a link into the shared folder, and the phone
app lists every draft, shows it in full and can send it:

```bash
mkdir ~/.kastrup/sync/drafts
rmdir ~/.kastrup/drafts && ln -s sync/drafts ~/.kastrup/drafts
```

Send on the phone moves the draft into `send/` in the shared folder.
Once a minute, with its check of scheduled messages, kastrup moves each
file there into the `scheduled` table, due now. The scheduled sender then
sends it, retries a failure every five minutes, and shows it in `+`
meanwhile. kastrup must be running on the laptop for this. The cost is
one `readdir` a minute, and none without `read_sync_dir`.

A mail postponed with `p` goes to the drop folder as
`postponed_<time>_<n>.eml`, so the phone lists it too. Recalled with `+`
and left with Esc, it goes back there. A mail begun on the phone and left
unsent comes the other way, as `phone_<time>.eml`.

### External fetch scripts (messenger / instagram)

Both `messenger` and `instagram` source types shell out to a Python script that drives a Marionette-controlled Firefox. The default location is `~/.kastrup/plugins/<name>.py`. Override per-source with:

```yaml
fetch_script: ~/path/to/messenger_fetch.py
```

`~/` and `$HOME` are expanded.

### Views

Views are user-defined filter recipes stored in the `views` table. Each row's `filters` is a JSON blob with a `rules` array of `{field, op, value}` triples:

```json
{"rules": [{"field":"folder","op":"like","value":"python.slack.|irc.libera."}]}
```

To express OR across heterogeneous criteria — e.g. one view for "everything related to project Foo, across email AND Slack AND IRC" — use `branches` instead of (or together with) `rules`. Each branch is an independent rule set; results are unioned:

```json
{
  "name": "Foo",
  "branches": [
    {"rules": [{"field":"folder","op":"=","value":"Customers.Foo"}]},
    {"rules": [{"field":"folder","op":"like","value":"python.slack.workspace.#foo"}]},
    {"rules": [{"field":"sender","op":"like","value":"foo"}]}
  ],
  "top_bg": "24"
}
```

There's nothing source-specific about which view-key gets a "chat" badge or layout — any view (numbered or F-key) can mix mail folders, chat channels, and sender / content patterns however the user wants.

Supported rule fields: `read`, `starred`, `folder`, `source_id`, `source_type`, `platform`, `sender`, `subject`. Supported `op` values: `=` (exact) and `like` (SQL `LIKE %value%`, pipe-separated value gives OR-of-LIKE within the field).

`sender` and `subject` always match anywhere and in any case, and `a|b`
matches either word. `"notify": true` beside `rules` shows a desktop box
(notify-send) for each new unread message in the view. A view written by
another program, such as sqlite3 or Claude, shows within five seconds.

## AI triage (`z` key)

Mail and chat make passable todo lists, but the bookkeeping is manual: read the message, decide if it's an event or a task, mentally route it. The `z` key delegates that triage to Claude.

Press `z` on any message:

1. **Optional hint** — kastrup prompts for free-text. Skip with Enter, or steer the result, e.g. `add as a reminder a week before the deadline mentioned in the linked PDF`.
2. **Triage call** — shells out to `~/.kastrup/triage.sh` (a small bash wrapper around `claude --print`). The system prompt at `~/.kastrup/triage-prompt.txt` constrains Claude to return a strict JSON array of action objects, with the current message subject / sender / folder / body and your tock calendar names + existing hyperlist categories as context.
3. **Multi-pick preview** — actions render in the right pane with `[x]` / `[ ]` markers. Space to toggle, j/k to move, Enter to commit selected, Esc to cancel.
4. **Commits** — calendar actions drop an ICS into `~/.tock/incoming/` (picked up by [Tock](https://github.com/isene/tock)); todo actions append to `~/.tasks/todo.hl` under the right category (creates the section if missing), atomically so an open scribe buffer reloads cleanly.
5. **History** — every triage decision logs to `~/.kastrup/triage.log` (rolling 20 entries). `:triage` displays the log in the right pane.

Both the prompt and the wrapper live as user-editable files in `~/.kastrup/` — tune the prompt without rebuilding kastrup. The shipped defaults install on first `z` use if missing.

Defaults the wrapper expects:

| File | Purpose |
|------|---------|
| `~/.kastrup/triage-prompt.txt` | System prompt sent to Claude |
| `~/.kastrup/triage.sh` | Shell wrapper around `claude --print` |
| `~/.tasks/todo.hl` | Destination [hyperlist](https://github.com/isene/hyperlist); edit in [scribe](https://github.com/isene/scribe) (which reloads on external append from v0.1.43) |
| `~/.tock/incoming/` | Drop folder for ICS events (existing Tock convention) |
| `~/.kastrup/triage.log` | Rolling history of triage decisions |

Action shapes Claude can return:

```json
[
  { "kind": "calendar",
    "title":        "Project kickoff",
    "when":         "2026-06-03T14:00:00+02:00",
    "duration_min": 60,
    "calendar":     "Work" },

  { "kind": "todo",
    "category":     "Personal",
    "text":         "Renew passport before travel" },

  { "kind": "clarify",
    "question":     "Body mentions both 'next week' and a fixed date — one event or two items?" }
]
```

A pure FYI message (newsletter, ack, etc.) returns `[]` — no actions, nothing to commit.

## Architecture

A detailed walk-through of the receive flows, send flows, auth matrix, threads and shared state, and the dedup scheme lives in [`docs/architecture.html`](docs/architecture.html). Open it locally for the rendered diagrams.

## Dependencies

Runtime: SQLite (bundled). Optional: `notmuch` (search), `montage` (multi-image compositing), `curl` (RSS feeds).

## Part of the Rust Terminal Suite

See the [Fe₂O₃ suite overview](https://github.com/isene/fe2o3) and the [landing page](https://isene.org/fe2o3/) for the full list of projects.

| Tool | Clones | Description |
|------|--------|-------------|
| [rush](https://github.com/isene/rush) | [rsh](https://github.com/isene/rsh) | Shell |
| [crust](https://github.com/isene/crust) | [rcurses](https://github.com/isene/rcurses) | TUI library |
| [kastrup](https://github.com/isene/kastrup) | [Heathrow](https://github.com/isene/heathrow) | Messaging hub |
| [pointer](https://github.com/isene/pointer) | [RTFM](https://github.com/isene/RTFM) | File manager |
| [scroll](https://github.com/isene/scroll) | [brrowser](https://github.com/isene/brrowser) | Web browser |
| [crush](https://github.com/isene/crush) | - | Rush config helper |

## License

[Unlicense](https://unlicense.org/) - public domain.

## Credits

Created by Geir Isene (https://isene.org) with extensive pair-programming with Claude Code.
