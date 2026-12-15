# Tempo

Created by [Pareekshith Krishna](https://github.com/pareekshithkrishna) and Ryan Lee.

Tempo is a distributed systems library written in Go for real-time applications that share state across clients. Clients apply commands immediately while a server determines their order. If a prediction conflicts with the server’s decision, Tempo rolls it back and replays pending commands. Tempo also handles automatic reconnection, state synchronization, and recovery from durable logs and checkpoints.

We built **Kung Fu Chess**, a real-time multiplayer chess game, on top of our custom Tempo library. Players see their moves immediately while Tempo keeps both boards in sync.

## Run Kung Fu Chess locally

With Go 1.22 or later installed, start the app from the repository root:

```sh
go run ./src
```

1. Open [the local chess app](http://127.0.0.1:8080), click **Create game** to play as White, and copy the room ID.
2. For Black, open the same URL in a different browser or a private window (⌘⇧N in Safari or Chrome on macOS). Regular windows in the same browser share White’s player cookie. Enter White’s room ID, click **Join game**, and check that the page says **Playing as Black**.
3. Select one of your pieces, then its destination. Both boards update automatically. Pending moves appear as ghost pieces, which may be brief on a local connection.

Press `Ctrl+C` in the terminal to stop the app.

## Play on two computers

Connect both computers to the same local network. Run the server on only one
computer from the repository root:

```sh
go run ./src
```

The web server listens on all IPv4 interfaces on port 8080. On the server
computer, open `http://localhost:8080`. Run `ipconfig` in PowerShell and find the
IPv4 address of the active Wi-Fi or Ethernet adapter. On the second computer,
open `http://<server-IPv4-address>:8080` (for example, `http://192.168.1.20:8080`).
The second computer only needs a browser; it does not need Go or a separate server.

Create a game on one computer, then enter its room ID and click **Join game** on
the other. If Windows Firewall prompts, allow the server on private networks.
If the page cannot be reached, check that inbound TCP port 8080 is allowed and
that the network permits communication between devices.

The optional demo delay below also works when playing on two computers.

## Demonstrate a rollback

Start the server with a five-second delay on White’s outgoing commands:

In Bash (macOS/Linux):

```sh
CHESS_DEMO_DELAY=5s go run ./src
```

In Windows PowerShell:

```powershell
$env:CHESS_DEMO_DELAY = "5s"
go run ./src
```

Stop an already running server with `Ctrl+C` before restarting with this setting.
The delay applies to White's outgoing commands; the piece cooldown remains two seconds.

1. Create a room as White and join as Black using the steps above. White’s registration also takes five seconds. Keep both windows visible.
2. Move White’s pawn from e2 to e4 and Black’s pawn from d7 to d5. Once both boards show the confirmed moves, wait two seconds for the pawns’ cooldowns.
3. As White, capture from e4 to d5. White sees a ghost pawn on d5 immediately. Within five seconds, use Black’s window to capture from d5 to e4.
4. Black’s capture reaches the sequencer first. White’s ghost disappears, the delayed move is rejected, and both boards show Black’s pawn on e4.

For normal play, omit `CHESS_DEMO_DELAY`.

PowerShell keeps the environment setting in the current terminal. To remove the
demo delay, stop the server with `Ctrl+C`, then run:

```powershell
Remove-Item Env:CHESS_DEMO_DELAY -ErrorAction SilentlyContinue
go run ./src
```

## Run correctness tests

From the repository root, run all Tempo correctness tests:

```sh
go test ./src/tempo
```

To also check for data races:

```sh
go test -race ./src/tempo
```

The test harness starts its own servers; you do not need to run the application first.

## Run benchmarks

From the repository root, run all Tempo benchmarks:

```sh
go test ./src/tempo -run '^$' -bench . -benchmem
```

`-run '^$'` skips correctness tests, `-bench .` selects all benchmarks, and
`-benchmem` reports memory allocations. The benchmark harness starts its own servers.

## Client reconnection

After detecting a broken connection, Tempo automatically reconnects to the same
server address, synchronizes the room, and resends unresolved commands with their
original IDs. Failed attempts back off from 100 ms to a maximum of 2 seconds between
attempts. `Leave()` stops recovery and cancels an in-flight reconnect.

During an outage, new `Submit()` calls can return a disconnected error; already
queued commands remain pending. Once recovery succeeds, submissions work again
without the application calling `Reconnect()`. Explicit `Reconnect()` remains
supported. Set `ClientConfig.DisableAutoReconnect` to true if the application needs
manual control. Server restart recovery requires the same server address and its
original durable storage; clients do not recreate a missing room.
