# Privacy Policy – Huawei Health Kit Exporter

_Last updated: 2026-12-12_

Huawei Health Kit Exporter ("the tool") is a free, open-source command-line program that you run on
your own computer to download a copy of your own Huawei Health data.

## What data the tool accesses

When you sign in with your HUAWEI ID and grant permission, the tool reads the Huawei Health data
types you authorize (for example steps, heart rate, sleep, activity records and other health data)
through the Huawei Health Kit API. Access is read-only: the tool never changes or deletes your data.

## Where your data goes

- With `export`, your health data is saved only as files on your own computer, in the folder you
  choose.
- With `sync-sheets`, which you run only if you choose to, your health data is written to Google
  Sheets spreadsheets in your own Google account. You sign in to Google yourself, with a Google
  OAuth client that you create. The tool asks Google only for access to the files it creates
  (`drive.file`), not to the rest of your Drive. A sync state file (by default
  `sheets-state.json`, next to the token file) lists the spreadsheets and the recently written
  rows' times. Google's processing of that data is governed by Google's privacy policy.
- Your sign-in tokens are stored on your computer, by default in your user configuration folder
  (on Linux `~/.config/huawei-health-kit-exporter/token.json`, and `google-token.json` for
  Google). On Linux and macOS these files are readable only by your user account.
- The tool communicates only with Huawei's servers (HUAWEI ID sign-in and Health Kit API) and, for
  `sync-sheets`, with Google's (Google sign-in and the Google Sheets API). It does not send your
  data to the developer or any other third party, and it contains no analytics, tracking or
  advertising.

The developer has no server and never receives, stores or processes your data.

## Your control

- You choose which data types to grant when you sign in.
- You can revoke the tool's access at any time in your HUAWEI ID account settings
  (or in the Huawei Health app under privacy / data sharing).
- You can revoke the Google access at any time at <https://myaccount.google.com/permissions>.
- To remove all data, delete the exported files, the token files and the sync state file from
  your computer, and the synced spreadsheets from your Google Drive.

Huawei's processing of your data is governed by Huawei's own privacy statement.

## Contact

Jan Holthuis – jan.holthuis@rub.de
