# Custom Terminal Module — How a Terminal Works & Build One

> Pairs with: [TerminalCell.java](TerminalCell.java) · [AnsiParser.java](AnsiParser.java) · [ScreenBuffer.java](ScreenBuffer.java) · [LineDiscipline.java](LineDiscipline.java) · [CommandParser.java](CommandParser.java) · [MiniShell.java](MiniShell.java) · [CustomTerminal.java](CustomTerminal.java) · [TerminalDemo.java](TerminalDemo.java)

---

## 1. The Big Surprise: "A Terminal" Is Actually 4 Separate Things

When you open a terminal and type `ls | grep java`, four distinct layers cooperate:

```mermaid
flowchart LR
    K["Keyboard<br/>(Keypress bytes)"] --> E["1. Terminal Emulator<br/>(Alacritty / iTerm2 / GNOME Terminal)<br/>Renders cell grid & sends bytes"]
    E -- "PTY Master" --> L["2. Kernel Line Discipline<br/>(n_tty in Linux)<br/>COOKED vs RAW mode, ECHO, Ctrl+C"]
    L -- "PTY Slave" --> S["3. Shell<br/>(bash / zsh / MiniShell)<br/>Lex, expand, parse, built-ins, fork/exec"]
    S -- "pipe / fork+exec" --> P["4. Child Program<br/>(ls, grep, vim, cat)<br/>Writes UTF-8 + ANSI codes"]
    P -- "stdout + ESC[...m" --> L
    L --> E
```

People often confuse **terminal emulator** with **shell**:
- The **terminal emulator** draws pixels/characters on screen, maintains the `rows × cols` cell grid, understands ANSI escape codes (`\033[31m`), and forwards keypresses.
- The **PTY (pseudo-terminal)** is a pair of virtual character devices created by the OS kernel (`master` ↔ `slave`). It tricks programs like `ls` and `vim` into thinking they are talking to a real hardware teleprinter from the 1970s.
- The **line discipline** sits inside the kernel between master and slave. It handles line buffering, echo, backspace, and turning `Ctrl+C` into `SIGINT`.
- The **shell** is just a regular user-space program reading lines, parsing pipes/redirections, running built-ins, and spawning child processes (`fork` + `exec`).

---

## 2. Real-World Component → Our Code Mapping

| Real System Layer | Real Implementation | Our Java 11 Class |
|---|---|---|
| Screen character cell | `Cell { char, fg, bg, attrs }` | [TerminalCell.java](TerminalCell.java) |
| VT100/ANSI escape parser | Paul Williams state machine (`vte` in Alacritty) | [AnsiParser.java](AnsiParser.java) |
| Terminal grid & scrollback | Terminal screen buffer | [ScreenBuffer.java](ScreenBuffer.java) |
| Kernel `n_tty` line discipline | `termios` (`ICANON`, `ECHO`, `ISIG`) | [LineDiscipline.java](LineDiscipline.java) |
| Shell lexer & AST parser | `bash` / `zsh` parser | [CommandParser.java](CommandParser.java) |
| Shell REPL & process wiring | `bash` / `zsh` (`fork`, `exec`, `pipe`, `dup2`) | [MiniShell.java](MiniShell.java) |
| Interactive line editor | GNU Readline / `zle` (`stty` raw mode) | [CustomTerminal.java](CustomTerminal.java) |
| End-to-end walkthrough | Demo script showing every layer | [TerminalDemo.java](TerminalDemo.java) |

---

## 3. Cooked (Canonical) vs Raw Mode

Run `stty -a` in any Linux terminal and you'll see flags like `icanon`, `echo`, and `isig`. Those control the kernel line discipline:

| Feature | `COOKED` (Canonical) Mode | `RAW` Mode |
|---|---|---|
| **When bytes arrive** | Buffered until you press `Enter` | Every single keypress arrives **immediately** |
| **Echo** | Kernel echoes what you type | App decides what (if anything) to draw |
| **Backspace** | Kernel erases last char + echoes `\b \b` | App receives raw `0x7F` / `0x08` byte |
| **`Ctrl+C` (`0x03`)** | Kernel converts it to `SIGINT` | App receives literal byte `0x03` |
| **`Ctrl+D` (`0x04`)** | Empty line → `EOF` | App receives literal byte `0x04` |
| **Who uses it** | Simple `cat`, `read`, fallback prompts | `vim`, `htop`, `ssh`, `CustomTerminal` prompt |

> Notice the clever trick in [CustomTerminal.java](CustomTerminal.java): just like `bash` + GNU Readline, it enters **RAW mode only while you are editing the prompt** (so arrow keys, `Tab`, and `Ctrl+L` work), then **restores COOKED mode before running every child command**! It also installs a JVM shutdown hook so your terminal never gets stuck in raw mode on exit.

---

## 4. In-Band Formatting: ANSI / VT100 Escape Sequences

Output from a program is just a flat byte stream — there is no separate "color channel." Formatting and cursor movement ride **in-band** using `ESC` (`0x1B` / `\033`):

```
ESC [ <param1> ; <param2> <finalChar>
```

Common CSI (Control Sequence Introducer) sequences supported by [AnsiParser.java](AnsiParser.java) and [ScreenBuffer.java](ScreenBuffer.java):

| Sequence | Meaning | Example |
|---|---|---|
| `ESC[31m` | Set foreground color (30–37, 90–97) | Red text |
| `ESC[1;32m` | Bold + Green | Success badge |
| `ESC[4m` / `ESC[7m` | Underline / Inverse video | Highlight |
| `ESC[0m` | Reset all attributes | Back to default |
| `ESC[A` / `B` / `C` / `D` | Cursor Up / Down / Right / Left | Line editor movement |
| `ESC[row;colH` | Move cursor to 1-based `(row, col)` | Full-screen TUIs |
| `ESC[2J` | Erase entire display | `clear` command |
| `ESC[K` | Erase from cursor to end of line | Progress bars (`\r\033[K...`) |

**Why a state machine?** Because PTYs and network sockets (like SSH!) can slice a stream **anywhere**. Chunk 1 might end with `\033[3` and chunk 2 might start with `1mOK`. A naive regex fails; a stateful parser stays in `CSI_PARAM` until the final byte (`m`, `H`, `K`, ...) arrives.

---

## 5. How a Shell Executes a Command

Every command line goes through 5 stages:

1. **Tokenize & Expand** ([CommandParser.java](CommandParser.java)):
   - `'literal $USER'` — single quotes disable expansion.
   - `"hello $USER"` — double quotes preserve spaces *and* expand `$VAR` / `$?`.
   - `~` / `~/...` — unquoted leading tilde expands to `$HOME`.
   - Operators split tokens: `|`, `<`, `>`, `>>`, `;`.
2. **Alias Expansion**: First word of each command checks the `aliases` map.
3. **Built-in vs External Dispatch**:
   - **Why MUST `cd`, `export`, `unset`, `alias`, and `exit` be built-ins?**
     Because in Unix, a child process inherits a *copy* of the parent's working directory and environment. If `cd` were an external `/bin/cd` binary, it would change its *own* directory and immediately exit — leaving your shell right where it started!
4. **Fork/Exec (`ProcessBuilder`)**: External commands launch in a child process with the shell's `cwd` and `env`.
5. **Pipes & Redirections**:
   - `cmd1 | cmd2` connects `cmd1`'s stdout to `cmd2`'s stdin.
   - `>` truncates the target file, `>>` appends, `<` reads stdin from a file.
   - The last command's exit status is saved into `$?`.

---

## 6. How to Run It

### A. Self-contained 4-Layer Walkthrough (works anywhere, even IntelliJ Run pane!)

```bash
cd /home/chauhan/Desktop/Google/localpractice
./mvnw -q compile exec:java -Dexec.mainClass="com.practice.terminal.TerminalDemo"
```

### B. Launch the Interactive Custom Terminal

Run this from a **real terminal** (so raw-mode arrow keys, `Tab` completion, and `Ctrl+L` activate):

```bash
./mvnw -q compile exec:java -Dexec.mainClass="com.practice.terminal.CustomTerminal"
```

Try these commands inside `mini-sh`:

```bash
help
type cd
type grep
export NAME=world
inspect 'echo '\''literal $NAME'\'' "hi $NAME" | tr a-z A-Z > out.txt'
echo "hi $NAME" | tr a-z A-Z
echo "last exit code was $?"
ansi
history
exit
```

---

## 7. Hands-On Experiments to Deepen Your Understanding

1. **Extend `AnsiParser` with 256-color (`38;5;<n>`) or Truecolor (`38;2;r;g;b`):** Parse multi-part SGR parameters inside `ScreenBuffer.applySgr(...)`.
2. **Add an Alternate Screen Buffer:** Full-screen apps like `vim` send `ESC[?1049h` on startup and `ESC[?1049l` on exit so your normal shell scrollback stays untouched!
3. **Add `&&` and `||` short-circuit operators:** Extend `CommandParser` so `false && echo no` skips the right side while `false || echo fallback` runs it.
4. **Upgrade pipelines to true streaming threads:** In [MiniShell.java](MiniShell.java), our multi-stage pipeline currently buffers bytes between stages for simplicity. Replace that with `PipedInputStream`/`PipedOutputStream` (or `ProcessBuilder.startPipeline`) so `yes | head -n 5` finishes instantly instead of blocking!
5. **Explore real Linux PTYs:** Read `man pty` and `man termios` — notice every flag in [LineDiscipline.java](LineDiscipline.java) maps 1-to-1 to the real C struct `termios`.
