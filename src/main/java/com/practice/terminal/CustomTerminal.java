package com.practice.terminal;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Interactive custom terminal + mini shell in pure Java 11!
 *
 * Run from a real terminal:
 *   ./mvnw -q exec:java -Dexec.mainClass="com.practice.terminal.CustomTerminal"
 *
 * How it works:
 *   1. Saves original TTY settings via `stty -g < /dev/tty`
 *   2. Enters RAW mode (`stty -icanon -echo -isig < /dev/tty`) ONLY while reading the prompt line,
 *      so our Java code receives every single keypress immediately (arrows, Tab, Backspace, Ctrl+C, Ctrl+L)
 *   3. Restores COOKED mode before launching every command (just like bash/zsh + GNU Readline!),
 *      so child programs (`ls`, `grep`, `cat`, `top`) behave completely normally
 *   4. Guarantees terminal settings are restored via `finally` AND a JVM shutdown hook
 *   5. Automatically falls back to plain line-buffered input when stdin is not a TTY
 *      (e.g., IntelliJ's Run pane or piped scripts).
 */
public final class CustomTerminal {

    private final MiniShell shell = new MiniShell();
    private String savedStty;
    private boolean rawModeSupported = false;

    public static void main(String[] args) throws IOException {
        new CustomTerminal().run();
    }

    public void run() throws IOException {
        boolean interactiveTty = detectAndSaveTty();
        if (interactiveTty) {
            Runtime.getRuntime().addShutdownHook(new Thread(this::restoreTty));
        }

        printBanner(interactiveTty);

        try {
            if (interactiveTty) {
                runRawRepl();
            } else {
                runPlainRepl();
            }
        } finally {
            restoreTty();
        }
        System.out.println("Bye! (exit code " + shell.getLastExitCode() + ")");
    }

    private void printBanner(boolean interactiveTty) {
        System.out.println("\033[1;36m=== Mini Custom Terminal (pure Java 11) ===\033[0m");
        if (interactiveTty) {
            System.out.println("Mode: RAW line editor (Up/Down history, Left/Right edit, Tab complete, Ctrl+L clear, Ctrl+D exit)");
        } else {
            System.out.println("Mode: Line-buffered fallback (no TTY detected; run in a real terminal for arrow keys & Tab)");
        }
        System.out.println("Type \033[1mhelp\033[0m, \033[1minspect 'echo \"hi $USER\" | tr a-z A-Z'\033[0m, \033[1mansi\033[0m, or \033[1mexit\033[0m.\n");
    }

    /** Fallback REPL when stdin is piped or running inside an IDE console without a real TTY. */
    private void runPlainRepl() throws IOException {
        BufferedReader reader = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        while (!shell.isExitRequested()) {
            System.out.print(shell.formatPrompt(false));
            System.out.flush();
            String line = reader.readLine();
            if (line == null) {
                System.out.println();
                break;
            }
            shell.executeLine(line);
        }
    }

    /** Full raw-mode REPL with manual cursor tracking, history navigation & Tab completion. */
    private void runRawRepl() throws IOException {
        InputStream in = System.in;
        while (!shell.isExitRequested()) {
            String prompt = shell.formatPrompt(true);
            String line;

            enterRawMode();
            try {
                line = readLineRaw(in, prompt);
            } finally {
                restoreTty();
            }

            if (line == null) {
                System.out.println();
                break;
            }
            shell.executeLine(line);
        }
    }

    /**
     * Reads one editable line in RAW mode.
     * Returns null on Ctrl+D (EOF) when the line is empty.
     */
    private String readLineRaw(InputStream in, String prompt) throws IOException {
        StringBuilder buf = new StringBuilder();
        int cursor = 0;

        List<String> history = shell.getHistory();
        int historyIndex = history.size();
        String savedDraft = "";

        System.out.print(prompt);
        System.out.flush();

        while (true) {
            int b = in.read();
            if (b == -1) {
                return null;
            }

            // Enter (\r or \n)
            if (b == '\r' || b == '\n') {
                System.out.print("\r\n");
                System.out.flush();
                return buf.toString();
            }

            // Ctrl+C (0x03): cancel current line (just like bash)
            if (b == 0x03) {
                System.out.print("^C\r\n");
                System.out.flush();
                return "";
            }

            // Ctrl+D (0x04): EOF only when line is empty
            if (b == 0x04) {
                if (buf.length() == 0) {
                    return null;
                }
                continue;
            }

            // Ctrl+L (0x0C): clear screen & redraw prompt
            if (b == 0x0C) {
                System.out.print("\033[2J\033[H");
                redrawLine(prompt, buf, cursor);
                continue;
            }

            // Ctrl+U (0x15): kill line before cursor
            if (b == 0x15) {
                if (cursor > 0) {
                    buf.delete(0, cursor);
                    cursor = 0;
                    redrawLine(prompt, buf, cursor);
                }
                continue;
            }

            // Ctrl+A (0x01): jump to start of line
            if (b == 0x01) {
                cursor = 0;
                redrawLine(prompt, buf, cursor);
                continue;
            }

            // Ctrl+E (0x05): jump to end of line
            if (b == 0x05) {
                cursor = buf.length();
                redrawLine(prompt, buf, cursor);
                continue;
            }

            // Backspace (DEL 0x7F or BS 0x08)
            if (b == 0x7F || b == 0x08) {
                if (cursor > 0) {
                    buf.deleteCharAt(cursor - 1);
                    cursor--;
                    redrawLine(prompt, buf, cursor);
                }
                continue;
            }

            // Tab (0x09): complete built-ins or filenames
            if (b == '\t') {
                cursor = handleTabComplete(prompt, buf, cursor);
                continue;
            }

            // Escape sequence (arrow keys: ESC [ A/B/C/D, Home/End/Delete)
            if (b == 0x1B) {
                int next = in.read();
                if (next == '[') {
                    int code = in.read();
                    if (code == 'A') { // Up arrow -> previous history entry
                        if (historyIndex > 0) {
                            if (historyIndex == history.size()) {
                                savedDraft = buf.toString();
                            }
                            historyIndex--;
                            buf.setLength(0);
                            buf.append(history.get(historyIndex));
                            cursor = buf.length();
                            redrawLine(prompt, buf, cursor);
                        }
                    } else if (code == 'B') { // Down arrow -> next history entry
                        if (historyIndex < history.size()) {
                            historyIndex++;
                            buf.setLength(0);
                            buf.append(historyIndex == history.size() ? savedDraft : history.get(historyIndex));
                            cursor = buf.length();
                            redrawLine(prompt, buf, cursor);
                        }
                    } else if (code == 'C') { // Right arrow
                        if (cursor < buf.length()) {
                            cursor++;
                            System.out.print("\033[C");
                            System.out.flush();
                        }
                    } else if (code == 'D') { // Left arrow
                        if (cursor > 0) {
                            cursor--;
                            System.out.print("\033[D");
                            System.out.flush();
                        }
                    } else if (code == 'H') { // Home
                        cursor = 0;
                        redrawLine(prompt, buf, cursor);
                    } else if (code == 'F') { // End
                        cursor = buf.length();
                        redrawLine(prompt, buf, cursor);
                    } else if (code == '3') { // Delete key: ESC [ 3 ~
                        int tilde = in.read();
                        if (tilde == '~' && cursor < buf.length()) {
                            buf.deleteCharAt(cursor);
                            redrawLine(prompt, buf, cursor);
                        }
                    }
                }
                continue;
            }

            // Regular printable ASCII (and basic multi-byte UTF-8 continuation pass-through)
            if (b >= 0x20) {
                buf.insert(cursor, (char) b);
                cursor++;
                redrawLine(prompt, buf, cursor);
            }
        }
    }

    /** Redraws the entire input line using ANSI carriage-return + erase-line + cursor-back. */
    private void redrawLine(String prompt, StringBuilder buf, int cursor) {
        StringBuilder out = new StringBuilder();
        out.append('\r').append("\033[2K").append(prompt).append(buf);
        int moveLeft = buf.length() - cursor;
        if (moveLeft > 0) {
            out.append("\033[").append(moveLeft).append('D');
        }
        System.out.print(out.toString());
        System.out.flush();
    }

    private int handleTabComplete(String prompt, StringBuilder buf, int cursor) {
        int wordStart = cursor;
        while (wordStart > 0 && !Character.isWhitespace(buf.charAt(wordStart - 1))) {
            wordStart--;
        }
        String prefix = buf.substring(wordStart, cursor);
        boolean isFirstWord = (wordStart == 0);

        List<String> matches = new ArrayList<>();
        if (isFirstWord) {
            for (String b : shell.getBuiltins()) {
                if (b.startsWith(prefix)) {
                    matches.add(b);
                }
            }
        }

        // Also offer files/directories from the current working directory
        Path dir = shell.getCwd();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(dir)) {
            for (Path entry : stream) {
                String name = entry.getFileName().toString();
                if (name.startsWith(prefix)) {
                    matches.add(Files.isDirectory(entry) ? name + "/" : name);
                }
            }
        } catch (IOException ignored) {
        }

        Collections.sort(matches);
        if (matches.isEmpty()) {
            return cursor;
        }
        if (matches.size() == 1) {
            String completion = matches.get(0);
            buf.replace(wordStart, cursor, completion);
            int newCursor = wordStart + completion.length();
            redrawLine(prompt, buf, newCursor);
            return newCursor;
        }

        // Multiple matches: print them below and redraw the prompt
        System.out.print("\r\n" + String.join("  ", matches) + "\r\n");
        redrawLine(prompt, buf, cursor);
        return cursor;
    }

    private boolean detectAndSaveTty() {
        if (System.console() == null) {
            return false;
        }
        String os = System.getProperty("os.name", "").toLowerCase();
        if (os.contains("win")) {
            return false;
        }
        try {
            String state = runStty("-g");
            if (state != null && !state.isBlank()) {
                savedStty = state.trim();
                rawModeSupported = true;
                return true;
            }
        } catch (Exception ignored) {
        }
        return false;
    }

    private void enterRawMode() {
        if (!rawModeSupported) {
            return;
        }
        try {
            // -icanon: disable line buffering (read byte-by-byte)
            // -echo:   disable kernel auto-echo (our Java code draws the line)
            // -isig:   deliver Ctrl+C / Ctrl+Z as raw bytes 0x03 / 0x1A instead of killing JVM
            runStty("-icanon", "-echo", "-isig", "min", "1", "time", "0");
        } catch (Exception ignored) {
        }
    }

    private void restoreTty() {
        if (!rawModeSupported || savedStty == null) {
            return;
        }
        try {
            runStty(savedStty);
        } catch (Exception ignored) {
        }
    }

    private String runStty(String... args) throws IOException, InterruptedException {
        List<String> cmd = new ArrayList<>();
        cmd.add("sh");
        cmd.add("-c");
        cmd.add("stty " + String.join(" ", args) + " < /dev/tty");
        Process proc = new ProcessBuilder(cmd).start();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (InputStream is = proc.getInputStream()) {
            byte[] buf = new byte[512];
            int n;
            while ((n = is.read(buf)) != -1) {
                out.write(buf, 0, n);
            }
        }
        int code = proc.waitFor();
        return code == 0 ? out.toString(StandardCharsets.UTF_8) : null;
    }
}
