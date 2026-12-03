# Aurral Tidal plugin

A download source plugin for [Aurral](https://docs.aurral.org) that downloads songs and albums from your own Tidal account, tagged and ready for your library, with cover art and lyrics in each file.

> Aurral plugins are in beta, so the plugin API can change between Aurral releases.

## Requirements

- An active Tidal subscription.
- For Hi-Res, your own Tidal API client ID. The built-in client tops out at `LOSSLESS`.
- Aurral with plugin support. Tested on Aurral 3.2.0.

## Features

- Hi-Res FLAC (up to 24-bit/192 kHz), FLAC (16-bit/44.1 kHz) or AAC 320
- Songs, albums and quality upgrades
- From an album, downloads only the songs Aurral asks for
- Tags, cover art and lyrics written into each file
- Follows your Aurral quality profile, or a quality you type in

## Install

In Aurral, open **Settings > Plugins** and paste this repo's link:

```
https://github.com/iustinian91/aurral-tidal
```

Or copy `index.js` and `manifest.json` into a `tidal` folder inside the `plugins` folder of your Aurral data folder.

## Connect to Tidal

1. Press **Test** on the plugin's page.
2. Open the link it shows and approve the login.
3. Press **Test** again. It shows `Connected to Tidal as …` and the quality source in use.

The plugin logs in with a built-in Tidal client (the same one tiddl uses), so you don't need a client ID.

### Hi-Res with your own client ID

Enter your **Client ID** before pressing **Test**. Add a **Client secret** only if your client has one. Changing the client ID logs you out, so press **Test** again to log in with it.

### Client IDs that log in through the browser

Some client IDs can't use the link login. For those, **Test** shows a sign-in address instead:

1. Open it and sign in. You land on a page that may show an error, which is expected.
2. Copy that page's whole address into **Login URL** and save.
3. Press **Test** again.

## Settings

| Setting | Values | Default |
|---|---|---|
| **Login** | | |
| Client ID | Your Tidal API client ID | Built-in client |
| Client secret | Only if your client ID has one | None |
| Login URL | The address you land on after a browser sign-in | None |
| **Quality** | | |
| Follow Aurral's quality profile | On: ask for the qualities your Aurral profile enables, in its order, and judge upgrades the way Aurral does. Off: **Quality** decides | Off |
| Quality | `HI_RES_LOSSLESS`, `LOSSLESS` or `HIGH` | `LOSSLESS` |
| Country code | Two letters, like `US` | Your Tidal account's country |
| **Files** | | |
| Cover size | `80`, `160`, `320`, `640` or `1280` pixels. Other numbers snap to the nearest | `1280` |
| Don't embed cover art | On / off | Off |
| Don't embed lyrics | On / off | Off |

Quality and cover size are typed in, because Aurral settings have no dropdown yet.

## How it works

### Quality

- With **Follow Aurral's quality profile** on, Aurral's tiers map to Tidal's: `flac-hires` = `HI_RES_LOSSLESS`, `flac-standard` = `LOSSLESS`, `m4a-320` = `HIGH`.
- **Quality** is used when the profile setting is off, or until Aurral's profile has been read once. A failed reread keeps the last profile read.
- A track that lacks the quality you want comes in the best one it has.
- If Tidal sends `LOSSLESS` for a Hi-Res track, your account or client ID isn't entitled to Hi-Res. Results are then capped at `LOSSLESS` until you log in again.

### Albums

Aurral tries an album first for many song requests. The plugin lists the album's files, Aurral picks the ones it wants, and only those are downloaded.

- A song request downloads just that song when the Tidal album lines up with the MusicBrainz release, title and position for every track.
- When it doesn't, Aurral keeps every file and the whole album downloads.
- An album request always downloads every track.
- Tracks are staged in the plugin's data folder (`pending/`) until Aurral takes them. Anything untouched for a day is removed.
- The log shows `kept N of M` for each album, so you can see which way each one went.

### Titles and tags

- Tidal's soundtrack note ("From The ViQueens Soundtrack" or `From "Aliens"`) and its "Album Version" or "Explicit" labels are left out of TITLE and kept in SUBTITLE, unless the request has them too.
- Songs get no track or disc numbers, because Aurral numbers them for the requested edition. Album tracks keep theirs.
- MusicBrainz IDs from the request are written only into a file that's the requested recording.

### When Tidal credits a different artist

Tidal and MusicBrainz sometimes credit the same recording differently, and Aurral then rejects every result.

- **Spelling.** If Tidal's spelling only differs by case or a trailing bracketed note (`Bad Meets Evil (Eminem & Royce)`), the plugin reports the requested spelling. A bracketed note counts only when the lengths agree too, since Tidal also writes same-named artists that way (`Nirvana (UK)`).
- **Proof.** If no result has the requested title by the requested artist, the plugin checks results with that title by other artists. It reports one as the requested artist only with proof that it's the same recording:
  - its ISRC maps to the requested recording at AurralBrainz (`data.aurral.org`, Aurral's MusicBrainz copy), or
  - it's on the requested album at the same track and disc number, within 2 seconds when MusicBrainz knows the length.

  A title and length alone are never enough. Upgrades use only the ISRC proof.
- **Credit.** Such a result names the requested artist first, then Tidal's names, in the search result and in the file's tags.
- **Several requested artists.** Aurral splits a credit only on commas and `&`, so it reads `Kane Brown with Swae Lee and Khalid` as one name. When Tidal credits every one of those names, the lengths agree within 3 seconds and the title matches (a "feat." note aside), the file's ARTIST tag carries the whole requested credit and ARTISTS lists it before Tidal's names.
- **Lookups.** Each search sends at most one ISRC lookup, and at most 20 a minute. If AurralBrainz is slow or down, the plugin goes on without it. It always uses `data.aurral.org`, because a plugin can't read Aurral's metadata server setting.

### Various Artists

- A "Various Artists" album is searched by its title alone, because Tidal credits compilations to their own name.
- Each file of a compilation names its own artist.
- Song requests by "Various Artists" are left as they are: Aurral matches them by each track's own artist.

## Privacy and network

- The plugin connects to `api.tidal.com`, `auth.tidal.com`, `login.tidal.com` and `resources.tidal.com`, and to `data.aurral.org` for ISRC lookups.
- It asks for API access, which gives it an admin key to Aurral. It uses the key only to read your quality profile, and only with **Follow Aurral's quality profile** on. That answer also holds other services' keys and passwords; the plugin keeps only the quality profile.

## Troubleshooting

The plugin's lines show in Aurral's log under `plugin:tidal`.

| You see | It means | Do this |
|---|---|---|
| `Not logged in to Tidal` | The login expired or was revoked | Press **Test** and log in again |
| `Track search "…": Tidal found N, returned M; first: …` | One song search and Tidal's top result | If Aurral still fails, compare that result's artist and title with the request |
| `Album "…": kept 1 of 14` | Aurral wanted 1 song, and only it downloads | Nothing |
| `Album "…": kept 14 of 14` | Whole album wanted, or names didn't line up with the release | Nothing; it's the same as before files support |
| `"…" isn't available to stream` | Tidal lists the track but won't play it in your country | Try another **Country code**, or another source |
| `Tidal sent LOSSLESS instead of HI_RES_LOSSLESS` | No Hi-Res for this account or client ID | Retry; later results are capped at `LOSSLESS` |
| `… took longer than 28 minutes` | A slow or stalled download | Retry |
| `Couldn't read Aurral's quality profile (…)` | Aurral didn't answer | Check API access; the last profile read, or **Quality**, is used meanwhile |

## Limits

- Each song or album has 28 minutes to download.
- Tidal can revoke the built-in client at any time. If logins start failing, enter your own **Client ID**.
- Tidal doesn't carry every version MusicBrainz knows, such as some extended mixes, so some requests have no match on Tidal.
