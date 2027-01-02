# CrossWatch

**CrossWatch (CW) connects the media servers and trackers you already use and keeps them in sync.** It's self-hosted middleware: it sits between services like Plex, Jellyfin, Floppy, SIMKL and Trakt, and syncs your watchlists, ratings, history, collections, playback progress and playlists between them.

You choose what syncs, in which direction and when. CW also sends what you're playing to your trackers through Watcher, **with no Plex Pass or Emby Premiere needed**. Manage it all from the web UI or CLI.

<p align="center" style="font-size:14px;">
<b>⭐ Star this repository to get updates</b><br>
</p>

<p align="center">
  <a href="https://github.com/cenodude/CrossWatch/releases/latest">
    <img src="https://img.shields.io/github/v/release/cenodude/CrossWatch?display_name=release&amp;sort=semver&amp;logo=github&amp;label=Latest%20Release&amp;style=for-the-badge" alt="Latest Release">
  </a>
  <a href="https://github.com/cenodude/CrossWatch/pkgs/container/crosswatch">
    <img src="https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/cenodude/CrossWatch/badges/ghcr-pulls.json&amp;style=for-the-badge" alt="GHCR Pulls">
  </a>
  <a href="https://wiki.crosswatch.app/getting-started/first-time-setup">
    <img src="https://img.shields.io/badge/Quick%20Start-Must%20read!-d93c4a?style=for-the-badge&amp;logo=gitbook" alt="Must-read: Quick Start">
  </a>
  <br>
  <a href="https://hub.docker.com/r/cenodude/crosswatch">
    <img src="https://img.shields.io/docker/pulls/cenodude/crosswatch?style=for-the-badge&amp;logo=docker&amp;label=Docker%20Pulls" alt="Docker Pulls">
  </a>
  <a href="https://hub.docker.com/r/cenodude/crosswatch">
    <img src="https://img.shields.io/docker/image-size/cenodude/crosswatch/latest?style=for-the-badge&amp;logo=docker&amp;label=Image%20Size" alt="Image Size">
  </a>
  <a href="https://hub.docker.com/r/cenodude/crosswatch/tags">
    <img src="https://img.shields.io/docker/v/cenodude/crosswatch?sort=semver&amp;style=for-the-badge&amp;logo=docker&amp;label=Docker%20Version" alt="Docker Version">
  </a>
</p>
<p align="center">

  <a href="https://www.crosswatch.app/" style="margin: 0 6px;">
    <img alt="Website" src="https://img.shields.io/badge/Website-crosswatch.app-B026FF?style=for-the-badge">
  </a>
  <a href="https://wiki.crosswatch.app/" style="margin: 0 6px;">
    <img alt="Wiki" src="https://img.shields.io/badge/Wiki-wiki.crosswatch.app-B026FF?style=for-the-badge">
  </a>
  <a href="https://www.reddit.com/r/CrossWatchApp/" style="margin: 0 6px;">
    <img alt="Reddit" src="https://img.shields.io/badge/Reddit-r%2FCrossWatchApp-ff4500?style=for-the-badge&logo=reddit&logoColor=white">
  </a>
  <a href="https://discord.gg/ruEhDDMPr9" style="margin: 0 6px;">
    <img alt="Discord" src="https://img.shields.io/badge/Discord-Join%20chat-5865F2?style=for-the-badge&logo=discord&logoColor=white">
  </a>
</p>

<img width="1400" alt="CrossWatch on a computer and a phone: Sync, Hub, Compare, Calendar, Downloads and Library, with all supported services below" src="images/crosswatch-showcase.webp" />

## Is CrossWatch a tracker?

Not in the way Floppy, SIMKL or Trakt are. Those are places to keep your watch history. CrossWatch connects them to each other and to your media servers.

| | Trackers such as Floppy, SIMKL and Trakt | CrossWatch |
| --- | --- | --- |
| **Main job** | Keep a record of what you watch | Connect your services and keep them in sync |
| **Your data** | Lives in that tracker | Moves between the services you choose |
| **Together** | Connect to CW as a provider | Syncs them with your other services |

So you don't have to choose. Keep the tracker you like and use CW to connect it to the rest.

**What about the CW Tracker?** CW includes an optional local tracker. Use it to keep a copy of your data on your own server, or sync with it like any other provider.

## Who is CW for?

CW is an advanced tool with a lot of options, made for people who like to set things up their own way. It isn't really meant for beginners. It helps if you know your way around Docker and don't mind reading the [wiki](https://wiki.crosswatch.app/).

New to CW? Start with one sync pair and use Interactive Sync to check the changes before you apply them.

## Why CW?

**Watcher doesn't need Plex Pass or Emby Premiere.** Set up multiple routes for your servers and users, and send playback activity to their chosen supported destinations.

You can also keep media servers in sync with each other, connect them to trackers, or sync between trackers. Choose what to sync: watchlists, ratings, history, collections, playback progress and playlists, depending on provider support. Run pairs manually or on a schedule.

Manage it all from one place: accounts, Watcher routes, syncs, current playback and a combined watchlist. Profiles keep your setup separate from those of friends and family.

Keep your data with you, without being tied to one tracker. Sync it across the services you use and, if you like, keep local snapshots in the CW Tracker.

When you need more control, Interactive Sync lets you review changes before applying them. The Analyzer helps you check missing items, and saved mappings let you fix wrong matches, anime episode numbering, and split or combined episodes for future syncs.

## Features

- Watcher with multiple routes for different servers and users. **No Plex Pass or Emby Premiere needed.**
- Server-to-server, server-to-tracker and tracker-to-tracker sync, where supported.
- Sync watchlists, ratings, history, collections, playback progress and playlists. Rewatches too, for supported trackers.
- Multiple accounts, separate profiles and managed users who can handle their own pairs, routes and schedule.
- Interactive Sync to review additions, updates and removals before applying them.
- Webhook scrobbling for supported providers.
- Custom mappings for wrong matches, anime IDs, and split or combined episodes.
- An optional local CW Tracker that keeps a copy of your data on your own server.
- Optional Radarr and Sonarr integration: request movies and shows, follow downloads, manage your library and let Autopilot do the rest.
- Optional AI help: ask CrossWatch advice with your own AI model. It can suggest. You can also give AI apps like Claude, Codex or Cursor read-only access. Off until you set it up.

## For the whole household

One CW installation can serve everyone at home, and each person keeps their own history.

- **Profiles** group a person's accounts, sync pairs, Watcher routes and webhooks. A login is optional.
- **Managed users** sign in and see only what belongs to them. You decide whether they can manage their own pairs, routes and schedule, or only look.
- **Identities** keep people apart on a shared media server. When Carmen watches a movie on Plex, CW marks it as watched for Carmen on Jellyfin, and for nobody else.

Trackers work per person: everyone connects their own Trakt, SIMKL or other account. Read more about [managed users](https://wiki.crosswatch.app/crosswatch/settings/connections/managed-users) and [multiple media server users](https://wiki.crosswatch.app/crosswatch/settings/connections/media-servers/multiple-media-server-users).

## Supported integrations

CW works with Plex, Jellyfin, Emby, Silo, Tofa, SIMKL, Floppy, FlickList, Trakt, WeTrakr, AniList, MyAnimeList (MAL), Kitsu, TMDb, MDBList, Movie Paradise, PublicMetaDB, PunchPlay, BingeBase, Scrob, Tautulli, Tracearr, Kodi, Nuvio, Stremio and its own local CW Tracker.

You can also bring in your streaming history with [CrossWatch Fetcher](https://wiki.crosswatch.app/crosswatch/settings/connections/streaming-services/crosswatch-fetcher), a browser extension for Chrome, Edge, Brave and Firefox (beta).

Connect Radarr and Sonarr to download titles. They don't take part in syncs.

Not every integration supports every feature. Some sync lists and history; others report playback activity. Setup details are in the [wiki](https://wiki.crosswatch.app/).

## Installation

The examples below use Docker. See the [installation guide](https://wiki.crosswatch.app/getting-started/installation) for more details.

### Docker Compose

Save this as `compose.yaml`:

```yaml
services:
  crosswatch:
    image: ghcr.io/cenodude/crosswatch:latest
    container_name: crosswatch
    ports:
      - "8787:8787"
    environment:
      TZ: Europe/Amsterdam
    volumes:
      - crosswatch_config:/config
    restart: unless-stopped

volumes:
  crosswatch_config:
```

Change `TZ` to your timezone, then run this from the same folder:

```bash
docker compose up -d
```

### Docker run

Or run it directly from Bash:

```bash
docker run -d \
  --name crosswatch \
  -p 8787:8787 \
  -v crosswatch_config:/config \
  -e TZ=Europe/Amsterdam \
  --restart unless-stopped \
  ghcr.io/cenodude/crosswatch:latest
```

Both examples store persistent data in a Docker volume mounted at `/config`. Keep that volume when replacing or updating the container.

### Your first sync

Open [http://localhost:8787](http://localhost:8787). If Docker is running on another machine, use that machine's address with port `8787`.

CrossWatch asks for a setup code when you create your administrator. You can find it in the container log:

```bash
docker logs crosswatch
```

1. Connect the accounts you want to use.
2. Create a sync pair: choose which services to connect and what to sync.
3. Run the pair and check the results. Use Interactive Sync if you'd like to review changes before applying them.
4. Add a schedule if you want it to run automatically.

See the [first-time setup guide](https://wiki.crosswatch.app/getting-started/first-time-setup) for the full setup.

## Scrobbling

**Watcher** reports playback from Plex, Emby, Jellyfin, Silo, Tofa, Kodi and Scrob to supported trackers. No Plex Pass or Emby Premiere needed for Watcher.

You can also use **webhooks** from Plex, Emby and Jellyfin. Anime ID mapping is available for Watcher and webhooks with supported providers.

### Kodi

The [CrossWatch for Kodi add-on](https://github.com/crosswatch-app/kodi-addon) reports playback and household viewers, and supports ratings directly in the add-on. Set up a Watcher route per viewer and they each get their own history, even when sharing a Kodi profile. With library sync it also keeps Kodi's library in step with each viewer's services, both ways: watched state, ratings and resume points. See the [add-on's library sync guide](https://crosswatch-app.github.io/kodi-addon/library-sync/).

## Downloads and requests

Connect your own Radarr and Sonarr servers to download movies and shows from CW. They do the downloading, CW gives you one place to manage it. You can connect several servers and share them between profiles.

- **Request** titles from your watchlist, lists, calendar and the rest of the Hub, and see what you already have.
- **My requests** shows each person what they asked for, from request to ready to watch.
- **Downloads** shows progress, tells you why something is stuck and lets you retry or remove it.
- **Library** lets you filter, change and delete what is on your servers, one title or many at once.
- **Autopilot** can get the next episodes of what you watch, download new titles from your watchlists, search for missing titles and replace stuck downloads. Each rule is off until you turn it on.

Read more in the [Downloads guide](https://wiki.crosswatch.app/crosswatch/tools/downloads).

## Mappings

Sometimes the same episode has a different number on another service, or a title gets matched to the wrong movie. You can correct titles, IDs, seasons and episodes, then save the mapping for future syncs. Split and combined episodes are supported, and you can import or export your mappings.

Anime ID mapping, powered by AniBridge and animeApi, supports AniList, MyAnimeList, Kitsu, SIMKL and CW Tracker pairs.

## Tools

Use the **Analyzer** when something hasn't synced as expected. You can compare snapshots, find missing items and watch time differences, fix wrong matches, check pending retries and release blocked items.

| Tool | What you can do |
| --- | --- |
| Editor | Inspect, add or block items, manage saved mappings, and handle split or combined episodes. |
| Sync topology advisor | See your sync routes and spot overlapping paths. |
| Playback Progress Manager | View and edit unfinished playback sessions across providers. |
| Import and Export | Import tracker files or export your data. |
| Events and Logs | Look through sync history, investigate problems, and filter logs by pair or run. |
| Captures | Roll back provider watchlists, ratings and history. |

There's also a unified watchlist, a player card showing what's playing, and notifications for sync progress and pending reviews. Schedules can be simple or configured per pair.

For Plex, you can import history for removed items into your CW Tracker.

## Backup and recovery

Use **Backup & Restore** to back up CrossWatch (including mappings, blocks and custom anime rules), selected CW trackers and saved captures. Save locally, with an optional copy to Nextcloud/WebDAV or a mounted folder. Schedule automatic backups, follow their progress and restore saved data from the same dialog.

Recover one tracker as a new instance, or restore only mappings and blocks, custom anime rules or saved captures. Mount optional backup storage at `/backups`, or set `CW_BACKUP_ROOT` to another absolute path inside the container.

## Running without the web UI

Add `-e CW_CLI_ONLY=1` to the Docker command, or `CW_CLI_ONLY: "1"` under `environment` in Compose. The API, CLI, webhooks and auth callbacks keep working.

## Sync mode

The default `process` mode helps keep the web UI responsive during syncs. To switch back to the previous mode, set `"sync_execution": "thread"` under `"runtime"` in `config.json`.

## Memory allocator

The Docker image runs CW with jemalloc, memory used during a sync is returned afterwards. To use the default Python allocator instead, add `-e CW_ALLOCATOR=default` to the Docker command, or `CW_ALLOCATOR: "default"` under `environment` in Compose.

## Run once and exit

For cron, Kubernetes CronJobs or another external scheduler, use `run-once`. Set up your accounts and sync pairs first:

```bash
docker run --rm \
  -v crosswatch_config:/config \
  -e TZ=Europe/Amsterdam \
  ghcr.io/cenodude/crosswatch:latest \
  run-once
```

Use the volume that contains your existing configuration. If you set up CW with Compose, its volume name normally includes the Compose project name; replace `crosswatch_config` above with that volume's actual name.

To run specific pairs, use their IDs, numbers or unique prefixes. Replace the example IDs below with your own:

```bash
docker run --rm \
  -v crosswatch_config:/config \
  ghcr.io/cenodude/crosswatch:latest \
  run-once --pair pair_07c3 --pair pair_91ab
```

The command exits with `0` on success and `1` if the sync reports errors or cancellation. Add `--fail-on-unresolved` if you also want unmatched items to fail the job.

## Help and feedback

Setup docs are in the [wiki](https://wiki.crosswatch.app/). For questions and discussion, there's [r/CrossWatchApp](https://www.reddit.com/r/CrossWatchApp/) and the [Discord server](https://discord.gg/ruEhDDMPr9).

Please report bugs in [Issues](https://github.com/cenodude/CrossWatch/issues), with steps to reproduce them and what went wrong.

Read [CONTRIBUTING.md](CONTRIBUTING.md) before sending a PR. For security reports, see [SECURITY.md](SECURITY.md). The license is in [LICENSE](LICENSE).

## Support and sponsors

<p align="center">
  <a href="https://www.buymeacoffee.com/cenodude">
    <img alt="Buy Me a Coffee" src="https://img.shields.io/badge/Buy%20Me%20a%20Coffee-support-ffdd00?style=for-the-badge&amp;logo=buy-me-a-coffee&amp;logoColor=000000">
  </a>
</p>

Every cent donated through Buy Me a Coffee goes directly to the **ALS Foundation in the Netherlands**.

<p align="center">
  <a href="https://www.gitbook.com/">
    <img alt="GitBook" src="https://img.shields.io/badge/GitBook-sponsored-3884ff?style=for-the-badge&amp;logo=gitbook&amp;logoColor=white">
  </a>
</p>

Thanks to our sponsors for supporting CW.
