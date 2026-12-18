package com.practice.terminal;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Self-contained walkthrough demonstrating every layer of a real Unix terminal:
 *
 *   Demo 1: Kernel TTY Line Discipline (COOKED vs RAW mode, Echo, Backspace, Ctrl+C)
 *   Demo 2: Shell Lexer, Variable Expansion & Pipeline AST (CommandParser)
 *   Demo 3: Streaming VT100/ANSI Escape Sequence Parser + ScreenBuffer Grid
 *   Demo 4: Live MiniShell Execution (built-ins, external pipes, redirections, $?)
 *
 * Run with:
 *   ./mvnw -q exec:java -Dexec.mainClass="com.practice.terminal.TerminalDemo"
 */
public final class TerminalDemo {

    private TerminalDemo() {
    }

    public static void main(String[] args) throws IOException {
        demo1LineDiscipline();
        System.out.println();
        demo2CommandParser();
        System.out.println();
        demo3AnsiParserAndScreenBuffer();
        System.out.println();
        demo4MiniShellExecution();
    }

    private static void demo1LineDiscipline() {
        System.out.println("=== DEMO 1: Kernel Line Discipline (COOKED vs RAW mode) ===");

        // A. COOKED mode: typing "ecoh", Backspace x2, "ho hi", Enter, then "kill" + Ctrl+C
        StringBuilder echoed = new StringBuilder();
        StringBuilder delivered = new StringBuilder();
        LineDiscipline tty = new LineDiscipline(new LineDiscipline.Listener() {
            @Override
            public void onEcho(String text) {
                echoed.append(text);
            }

            @Override
            public void onProcessInput(String data) {
                delivered.append("[").append(data.replace("\n", "\\n")).append("] ");
            }

            @Override
            public void onSignal(String signalName) {
                delivered.append("<SIGNAL:").append(signalName).append("> ");
            }

            @Override
            public void onEof() {
                delivered.append("<EOF> ");
            }
        });

        System.out.println("  -- COOKED (canonical) mode --");
        tty.feed("ecoh\u007F\u007Fho hi\n");
        tty.feed("sleep 10\u0003"); // Ctrl+C
        tty.feed("\u0004");         // Ctrl+D on empty line
        System.out.println("  Echoed to screen : " + visualize(echoed.toString()));
        System.out.println("  Sent to shell    : " + delivered.toString().trim());

        // B. RAW mode: every single keypress arrives immediately, no Ctrl+C translation
        echoed.setLength(0);
        delivered.setLength(0);
        tty.setMode(LineDiscipline.Mode.RAW);
        tty.setEcho(false);

        System.out.println("  -- RAW mode (no echo, no buffering, no signal translation) --");
        tty.feed("ls\u0003");
        System.out.println("  Echoed to screen : " + visualize(echoed.toString()));
        System.out.println("  Sent to app      : " + visualize(delivered.toString()).trim());
    }

    private static void demo2CommandParser() {
        System.out.println("=== DEMO 2: Shell Lexer, Expansion & Pipeline Parser ===");

        Map<String, String> env = new TreeMap<>();
        env.put("USER", "alex");
        env.put("HOME", "/home/alex");
        int lastExitCode = 0;

        String[] samples = {
                "echo 'literal $USER' \"hello $USER\" ~/notes.txt",
                "grep error app.log | sort | uniq -c > summary.txt ; echo \"status=$?\""
        };

        for (String line : samples) {
            System.out.println("  Input    : " + line);
            List<CommandParser.Token> tokens = CommandParser.tokenize(line, env, lastExitCode);
            System.out.println("  Tokens   : " + tokens);
            List<CommandParser.Pipeline> pipelines = CommandParser.parse(line, env, lastExitCode);
            System.out.println("  Pipelines: " + pipelines);
        }
    }

    private static void demo3AnsiParserAndScreenBuffer() {
        System.out.println("=== DEMO 3: Streaming ANSI/VT100 Parser + ScreenBuffer Grid ===");

        ScreenBuffer screen = new ScreenBuffer(5, 34);
        AnsiParser parser = new AnsiParser(screen);

        // Intentionally split ANSI escape sequences across chunk boundaries (like real PTY/TCP reads!)
        String[] fragmentedChunks = {
                "\033[1;3",
                "2mOK\033[0m  Mini",
                "Term v1\r\n",
                "Loading...\r\033[K\033[33mReady!\033[0m\r\n",
                "\033[4;5H\033[4;34mCursor Jump\033[0m",
                "\033[5;1Hrow5 line\r\n", // triggers scrollback!
                "after scroll"
        };

        System.out.printf("  Feeding %d fragmented chunks containing split ESC[...] sequences...%n",
                fragmentedChunks.length);
        for (String chunk : fragmentedChunks) {
            parser.feed(chunk);
        }

        System.out.println(screen.renderPlainBox());
        System.out.println("  Scrollback[0] : \"" + screen.getScrollback().get(0) + "\"");
        System.out.println("  Styled runs   :");
        for (String run : screen.inspectStyledRuns()) {
            System.out.println("    " + run);
        }
    }

    private static void demo4MiniShellExecution() throws IOException {
        System.out.println("=== DEMO 4: Live MiniShell Execution (Built-ins + Pipes + Redirects) ===");

        Path tempDir = Files.createTempDirectory("mini-term-demo-");
        ByteArrayOutputStream outBuf = new ByteArrayOutputStream();
        PrintStream captureOut = new PrintStream(outBuf, true, StandardCharsets.UTF_8);

        MiniShell shell = new MiniShell(captureOut, captureOut);
        String[] commands = {
                "cd " + tempDir.toString(),
                "export GREETING=hello",
                "type cd",
                "echo \"$GREETING custom terminal\" > note.txt",
                "echo \"second line\" >> note.txt",
                "cat note.txt | tr a-z A-Z",
                "echo \"last_exit=$?\""
        };

        for (String cmd : commands) {
            outBuf.reset();
            int code = shell.executeLine(cmd);
            String output = outBuf.toString(StandardCharsets.UTF_8).stripTrailing();
            System.out.printf("  $ %-45s [exit=%d]%n", cmd, code);
            if (!output.isEmpty()) {
                for (String line : output.split("\n")) {
                    System.out.println("      " + line);
                }
            }
        }

        // Clean up temporary directory
        Files.deleteIfExists(tempDir.resolve("note.txt"));
        Files.deleteIfExists(tempDir);
    }

    private static String visualize(String s) {
        if (s.isEmpty()) {
            return "<nothing>";
        }
        return s.replace("\u0003", "^C")
                .replace("\u0004", "^D")
                .replace("\b", "\\b")
                .replace("\n", "\\n");
    }
}
