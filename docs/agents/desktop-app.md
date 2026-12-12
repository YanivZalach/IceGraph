# Desktop app

The desktop app runs the same IceGraph backend and frontend on the user's machine, so the PyIceberg
backend can use the machine's own network, credentials and Hadoop setup. The Docker image stays the
server distribution; nothing below applies to it.

## Processes

- `backend/icegraph_desktop.py` is the entry point, and the PyInstaller entry.
- Without arguments, it runs the launcher, `backend/desktop/launcher.py`:
  - uses port 47231 on `127.0.0.1`, or a free port when it's taken, so the browser keeps the page's
    storage between launches;
  - starts the server as a child process (the same script with `--server`) with `ICEGRAPH_DESKTOP=true`,
    `APPLICATION_HOST=127.0.0.1`, `APPLICATION_PORT` and `PRODUCTION_MODE=true`;
  - opens the browser once the server answers;
  - writes the server's output to `icegraph.log`.
- The launcher restarts the server when it exits with code 75 (settings saved) and exits with any
  other code.
- The launcher holds an OS lock on `launcher.lock` in the config folder for its whole life; the OS
  releases it if the launcher crashes. A second launch can't take the lock, so it waits for the running
  app to answer at the port in `instance.json` and opens a tab on it instead of starting another one.
- If the server doesn't answer within two minutes, the launcher stops it and exits with code 1.
- In desktop mode, `main.run_server` exits when a thread-pool or desktop timer setting is out of range
  (`startup_settings_error`), so a server that would never answer exits instead.
- If the server exits before it answers, the launcher starts it once more with `DESKTOP_SAFE_MODE=true`.
  `env.py` then skips the config file, and the settings endpoint reports that IceGraph couldn't start
  with the saved settings, so `/setup` still opens and shows them for fixing. The next restart after a
  save runs normally.

## Server in desktop mode

- `env.py` reads the config file instead of `.env`. Real environment variables take precedence.
- `main.py` registers `backend/desktop/desktop_routes.py` only when `ICEGRAPH_DESKTOP` is set. Otherwise it
  registers `backend/desktop/desktop_unavailable_routes.py`, a request hook that answers every path under
  `/api/v1/desktop`, for any method and before routing, with a JSON 404, so a server deployment never has the settings handlers. In desktop mode, `main.py` also adds `reject_foreign_requests`:
  requests must use the app's own `127.0.0.1` or `localhost` host, and changes must come from its own
  origin.
- An invalid or missing backend setting doesn't stop the server; the settings endpoint reports it and
  the frontend opens `/setup`.
- Pages register with a heartbeat every 15 seconds and report closing on `pagehide`.
  `backend/desktop/desktop_session.py` stops the server `DESKTOP_IDLE_SHUTDOWN_SECONDS` after the last
  page closes, or `DESKTOP_STARTUP_GRACE_SECONDS` after start if no page opens. A page that stops sending
  heartbeats counts as closed after `DESKTOP_PAGE_TIMEOUT_SECONDS`, because hidden tabs slow their timers.

## Config file

`backend/desktop/config_file.py` owns the paths: `%APPDATA%\IceGraph` on Windows,
`$XDG_CONFIG_HOME/icegraph` or `~/.config/icegraph` elsewhere. `icegraph.json` is one JSON object of names
to string values, written atomically and owner-only on POSIX. A file that can't be read, isn't a JSON
object of strings, or has a name or value the environment can't hold, or a config-location variable,
loads nothing, and the settings endpoint reports it so `/setup` shows the error.
Variables already set when the server starts win over the file. Saving rejects invalid names,
multi-line or NUL values, values the environment can't hold, non-integer values for integer `Env` settings, out-of-range values for the
thread-pool, shutdown and desktop timer settings (`MINIMUM_BY_SETTING`, `MAXIMUM_BY_SETTING`: the page
timeout must stay well above the 15-second heartbeat), the launcher's own
variables, the variables that locate the config file (`XDG_CONFIG_HOME`, `APPDATA`, `HOME`, `USERPROFILE`)
and invalid backend settings, so a saved file can't stop the next launch.

## Packaging

- `packaging/icegraph.spec` bundles the backend with the frontend build as `static`. It leaves out
  `pyspark/jars`, which the Spark Connect client doesn't use.
- `.github/workflows/desktop-publish.yml` builds it on Linux, Windows and macOS runners and packages an
  AppImage, an Inno Setup installer and a `.dmg`.
- `release.yml` attaches them to the GitHub release.
- PyInstaller and Pillow are build-only tools, pinned in the workflow and run with `uv run --with`; they
  are not project dependencies.
- The installers are unsigned.
