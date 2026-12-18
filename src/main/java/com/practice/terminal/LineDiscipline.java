package com.practice.terminal;

/**
 * Simulates the OS kernel's TTY Line Discipline (n_tty on Linux).
 *
 * When you press a key, the bytes do NOT go straight to bash or Python!
 * They pass through the kernel's Line Discipline inside the PTY pair:
 *
 *   Keyboard -> Terminal Emulator -> PTY master -> [Line Discipline] -> PTY slave -> Shell
 *
 * The Line Discipline has two classic modes:
 *   1. CANONICAL ("cooked") mode — default for normal shells/CLI prompts:
 *        - Buffers characters until Enter (\n or \r)
 *        - Echoes typed characters back to the screen (ECHO)
 *        - Handles Backspace (0x7F / 0x08) and Ctrl+U (kill line)
 *        - Turns Ctrl+C (0x03) into SIGINT instead of passing byte 0x03
 *        - Turns Ctrl+D (0x04) on an empty line into EOF
 *   2. RAW mode — used by vim, htop, ssh, and custom line editors (like ours!):
 *        - Every single byte goes straight to the application immediately
 *        - No automatic echo, no line buffering, no Ctrl+C signal translation
 */
public final class LineDiscipline {

    public enum Mode {
        COOKED,
        RAW
    }

    public interface Listener {
        /** Bytes echoed back to the terminal display (e.g., typed chars, "\b \b", "^C\n"). */
        void onEcho(String text);

        /** Data delivered to the foreground process (full line in COOKED, 1 char in RAW). */
        void onProcessInput(String data);

        /** Control signal synthesized from Ctrl+C (SIGINT) or Ctrl+Z (SIGTSTP). */
        void onSignal(String signalName);

        /** End-of-file synthesized from Ctrl+D on an empty line in COOKED mode. */
        void onEof();
    }

    private final Listener listener;
    private final StringBuilder lineBuffer = new StringBuilder();
    private Mode mode = Mode.COOKED;
    private boolean echo = true;

    public LineDiscipline(Listener listener) {
        this.listener = listener;
    }

    public Mode getMode() {
        return mode;
    }

    public void setMode(Mode mode) {
        this.mode = mode;
        this.lineBuffer.setLength(0);
    }

    public boolean isEcho() {
        return echo;
    }

    public void setEcho(boolean echo) {
        this.echo = echo;
    }

    public String getBufferedLine() {
        return lineBuffer.toString();
    }

    /** Feed a sequence of raw keystroke bytes/chars as if coming from the terminal emulator. */
    public void feed(String rawKeys) {
        for (int i = 0; i < rawKeys.length(); i++) {
            feedByte(rawKeys.charAt(i));
        }
    }

    /** Feed a single byte/char from the keyboard. */
    public void feedByte(char ch) {
        if (mode == Mode.RAW) {
            if (echo) {
                listener.onEcho(String.valueOf(ch));
            }
            listener.onProcessInput(String.valueOf(ch));
            return;
        }

        // --- COOKED (canonical) mode ---
        if (ch == 0x03) { // Ctrl+C -> SIGINT
            lineBuffer.setLength(0);
            if (echo) {
                listener.onEcho("^C\n");
            }
            listener.onSignal("SIGINT");
            return;
        }

        if (ch == 0x1A) { // Ctrl+Z -> SIGTSTP
            lineBuffer.setLength(0);
            if (echo) {
                listener.onEcho("^Z\n");
            }
            listener.onSignal("SIGTSTP");
            return;
        }

        if (ch == 0x04) { // Ctrl+D -> EOF if buffer empty, else flush buffer
            if (lineBuffer.length() == 0) {
                listener.onEof();
            } else {
                String flushed = lineBuffer.toString();
                lineBuffer.setLength(0);
                listener.onProcessInput(flushed);
            }
            return;
        }

        if (ch == 0x7F || ch == 0x08) { // DEL / Backspace
            if (lineBuffer.length() > 0) {
                lineBuffer.deleteCharAt(lineBuffer.length() - 1);
                if (echo) {
                    // Classic TTY backspace erase: step left, overwrite with space, step left again
                    listener.onEcho("\b \b");
                }
            }
            return;
        }

        if (ch == 0x15) { // Ctrl+U -> kill entire current line
            int erased = lineBuffer.length();
            lineBuffer.setLength(0);
            if (echo && erased > 0) {
                listener.onEcho("\b \b".repeat(erased));
            }
            return;
        }

        if (ch == '\r' || ch == '\n') {
            String line = lineBuffer.toString() + "\n";
            lineBuffer.setLength(0);
            if (echo) {
                listener.onEcho("\n");
            }
            listener.onProcessInput(line);
            return;
        }

        // Regular character: append to kernel buffer and optionally echo back
        lineBuffer.append(ch);
        if (echo) {
            listener.onEcho(String.valueOf(ch));
        }
    }
}
