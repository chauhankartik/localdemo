package com.practice.terminal;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * A working mini Unix shell built in pure Java 11.
 *
 * Implements the classic shell lifecycle:
 *   1. Expand aliases (first word)
 *   2. Tokenize + expand $VAR / $? / ~ + parse pipes & redirects (CommandParser)
 *   3. Execute built-in commands IN-PROCESS (because cd, export, alias, exit MUST mutate shell state!)
 *   4. Execute external commands via ProcessBuilder (fork/exec equivalent)
 *   5. Wire multi-stage pipelines (cmd1 | cmd2 | cmd3) using OS/stream pipes
 *   6. Handle redirections (<, >, >>) and capture exit status into $?
 */
public final class MiniShell {

    private static final Set<String> BUILTINS = Collections.unmodifiableSet(new LinkedHashSet<>(Arrays.asList(
            "pwd", "cd", "echo", "export", "unset", "env",
            "history", "alias", "unalias", "type", "clear",
            "inspect", "ansi", "help", "exit"
    )));

    private final Map<String, String> env = new TreeMap<>();
    private final Map<String, String> aliases = new LinkedHashMap<>();
    private final List<String> history = new ArrayList<>();

    private Path cwd;
    private Path previousCwd;
    private int lastExitCode = 0;
    private boolean exitRequested = false;

    private final PrintStream defaultOut;
    private final PrintStream defaultErr;
    private volatile Process activeProcess;

    public MiniShell() {
        this(System.out, System.err);
    }

    public MiniShell(PrintStream out, PrintStream err) {
        this.defaultOut = out;
        this.defaultErr = err;
        this.env.putAll(System.getenv());
        this.cwd = Paths.get(System.getProperty("user.dir")).toAbsolutePath().normalize();
        this.previousCwd = this.cwd;
        this.env.put("PWD", this.cwd.toString());
        if (!this.env.containsKey("HOME")) {
            this.env.put("HOME", System.getProperty("user.home", "/"));
        }
    }

    public Path getCwd() {
        return cwd;
    }

    public Map<String, String> getEnv() {
        return Collections.unmodifiableMap(env);
    }

    public List<String> getHistory() {
        return Collections.unmodifiableList(history);
    }

    public int getLastExitCode() {
        return lastExitCode;
    }

    public boolean isExitRequested() {
        return exitRequested;
    }

    public Set<String> getBuiltins() {
        return BUILTINS;
    }

    /** Called on Ctrl+C to terminate any currently running foreground child process. */
    public void interruptForeground() {
        Process proc = activeProcess;
        if (proc != null && proc.isAlive()) {
            proc.destroy();
        }
    }

    /** Execute a full command line (may contain ';', '|', '<', '>', '>>', quotes, $VAR). */
    public int executeLine(String rawLine) {
        String trimmed = rawLine.trim();
        if (trimmed.isEmpty()) {
            return lastExitCode;
        }
        history.add(rawLine);

        try {
            List<CommandParser.Pipeline> pipelines = CommandParser.parse(rawLine, env, lastExitCode);
            for (CommandParser.Pipeline pipeline : pipelines) {
                if (exitRequested) {
                    break;
                }
                lastExitCode = executePipeline(pipeline);
            }
        } catch (IllegalArgumentException e) {
            defaultErr.println("mini-sh: " + e.getMessage());
            lastExitCode = 2;
        } catch (Exception e) {
            defaultErr.println("mini-sh: " + e.getMessage());
            lastExitCode = 1;
        }
        return lastExitCode;
    }

    /** Format a readable prompt showing user, shortened cwd, and last exit code. */
    public String formatPrompt(boolean withColor) {
        String user = env.getOrDefault("USER", System.getProperty("user.name", "user"));
        String home = env.getOrDefault("HOME", System.getProperty("user.home", "/"));
        String displayPath = cwd.toString();
        if (displayPath.equals(home)) {
            displayPath = "~";
        } else if (displayPath.startsWith(home + File.separator)) {
            displayPath = "~" + displayPath.substring(home.length());
        }

        if (!withColor) {
            return String.format("%s@mini-term:%s [%d]$ ", user, displayPath, lastExitCode);
        }
        String statusColor = lastExitCode == 0 ? "\033[32m" : "\033[31m";
        return String.format("\033[1;36m%s@mini-term\033[0m:\033[1;34m%s\033[0m %s[%d]\033[0m$ ",
                user, displayPath, statusColor, lastExitCode);
    }

    private int executePipeline(CommandParser.Pipeline pipeline) throws Exception {
        List<CommandParser.SimpleCommand> stages = new ArrayList<>();
        for (CommandParser.SimpleCommand cmd : pipeline.commands) {
            stages.add(expandAlias(cmd));
        }

        // Single built-in with no pipeline runs cleanly in-process (supports <, >, >>)
        if (stages.size() == 1 && isBuiltin(stages.get(0).args.get(0))) {
            CommandParser.SimpleCommand cmd = stages.get(0);
            InputStream in = cmd.stdinFile != null
                    ? new BufferedInputStream(new FileInputStream(resolvePath(cmd.stdinFile).toFile()))
                    : InputStream.nullInputStream();
            OutputStream out = cmd.stdoutFile != null
                    ? new BufferedOutputStream(new FileOutputStream(resolvePath(cmd.stdoutFile).toFile(), cmd.appendStdout))
                    : defaultOut;
            try {
                return runBuiltin(cmd.args, in, out, defaultErr);
            } finally {
                out.flush();
                if (cmd.stdinFile != null) {
                    in.close();
                }
                if (cmd.stdoutFile != null) {
                    out.close();
                }
            }
        }

        // General multi-stage pipeline (supports mixing built-ins AND external commands!)
        int count = stages.size();
        byte[] pipedBytes = null;
        int exitCode = 0;

        for (int i = 0; i < count; i++) {
            CommandParser.SimpleCommand cmd = stages.get(i);
            boolean isFirst = (i == 0);
            boolean isLast = (i == count - 1);

            InputStream stageIn;
            boolean closeStageIn = false;
            if (cmd.stdinFile != null) {
                stageIn = new BufferedInputStream(new FileInputStream(resolvePath(cmd.stdinFile).toFile()));
                closeStageIn = true;
            } else if (!isFirst) {
                stageIn = new java.io.ByteArrayInputStream(pipedBytes == null ? new byte[0] : pipedBytes);
                closeStageIn = true;
            } else {
                stageIn = System.in;
            }

            OutputStream stageOut;
            ByteArrayOutputStream captureBuffer = null;
            boolean closeStageOut = false;
            if (cmd.stdoutFile != null) {
                stageOut = new BufferedOutputStream(
                        new FileOutputStream(resolvePath(cmd.stdoutFile).toFile(), cmd.appendStdout));
                closeStageOut = true;
            } else if (!isLast) {
                captureBuffer = new ByteArrayOutputStream();
                stageOut = captureBuffer;
            } else {
                stageOut = defaultOut;
            }

            try {
                if (isBuiltin(cmd.args.get(0))) {
                    exitCode = runBuiltin(cmd.args, stageIn, stageOut, defaultErr);
                } else {
                    exitCode = runExternal(cmd.args, stageIn, stageOut, defaultErr, isFirst && cmd.stdinFile == null);
                }
                stageOut.flush();
                if (captureBuffer != null) {
                    pipedBytes = captureBuffer.toByteArray();
                }
            } finally {
                if (closeStageIn) {
                    stageIn.close();
                }
                if (closeStageOut) {
                    stageOut.close();
                }
            }
        }
        return exitCode;
    }

    private int runExternal(
            List<String> args, InputStream in, OutputStream out, OutputStream err, boolean inheritStdin)
            throws IOException, InterruptedException {
        ProcessBuilder pb = new ProcessBuilder(args);
        pb.directory(cwd.toFile());
        pb.environment().clear();
        pb.environment().putAll(env);

        if (inheritStdin) {
            pb.redirectInput(ProcessBuilder.Redirect.INHERIT);
        }

        Process process;
        try {
            process = pb.start();
        } catch (IOException e) {
            printLine(err, "mini-sh: " + args.get(0) + ": command not found (" + e.getMessage() + ")");
            return 127;
        }

        activeProcess = process;
        Thread stdinPump = null;
        if (!inheritStdin) {
            stdinPump = startPump(in, process.getOutputStream(), true);
        }
        Thread stdoutPump = startPump(process.getInputStream(), out, false);
        Thread stderrPump = startPump(process.getErrorStream(), err, false);

        try {
            int code = process.waitFor();
            if (stdinPump != null) {
                stdinPump.join(200);
            }
            stdoutPump.join();
            stderrPump.join();
            return code;
        } finally {
            activeProcess = null;
        }
    }

    private Thread startPump(InputStream in, OutputStream out, boolean closeOut) {
        Thread t = new Thread(() -> {
            byte[] buf = new byte[4096];
            try {
                int read;
                while ((read = in.read(buf)) != -1) {
                    out.write(buf, 0, read);
                    out.flush();
                }
            } catch (IOException ignored) {
                // Broken pipe (SIGPIPE equivalent) when downstream exits early (e.g., `| head -1`)
            } finally {
                if (closeOut) {
                    try {
                        out.close();
                    } catch (IOException ignored) {
                    }
                }
            }
        });
        t.setDaemon(true);
        t.start();
        return t;
    }

    private CommandParser.SimpleCommand expandAlias(CommandParser.SimpleCommand cmd) {
        if (cmd.args.isEmpty()) {
            return cmd;
        }
        String first = cmd.args.get(0);
        String replacement = aliases.get(first);
        if (replacement == null) {
            return cmd;
        }
        List<String> expanded = new ArrayList<>();
        expanded.addAll(Arrays.asList(replacement.split("\\s+")));
        expanded.addAll(cmd.args.subList(1, cmd.args.size()));
        return new CommandParser.SimpleCommand(expanded, cmd.stdinFile, cmd.stdoutFile, cmd.appendStdout);
    }

    private boolean isBuiltin(String name) {
        return BUILTINS.contains(name);
    }

    private int runBuiltin(List<String> args, InputStream in, OutputStream out, OutputStream err) throws IOException {
        String cmd = args.get(0);
        switch (cmd) {
            case "pwd":
                printLine(out, cwd.toString());
                return 0;

            case "cd": {
                String target;
                if (args.size() == 1) {
                    target = env.getOrDefault("HOME", System.getProperty("user.home", "/"));
                } else if (args.get(1).equals("-")) {
                    target = previousCwd.toString();
                    printLine(out, target);
                } else {
                    target = args.get(1);
                }
                Path resolved = resolvePath(target);
                if (!Files.isDirectory(resolved)) {
                    printLine(err, "cd: no such directory: " + target);
                    return 1;
                }
                previousCwd = cwd;
                cwd = resolved;
                env.put("PWD", cwd.toString());
                return 0;
            }

            case "echo": {
                boolean newline = true;
                int start = 1;
                if (args.size() > 1 && args.get(1).equals("-n")) {
                    newline = false;
                    start = 2;
                }
                String joined = String.join(" ", args.subList(start, args.size()));
                if (newline) {
                    printLine(out, joined);
                } else {
                    out.write(joined.getBytes(StandardCharsets.UTF_8));
                }
                return 0;
            }

            case "export":
                if (args.size() == 1) {
                    for (Map.Entry<String, String> entry : env.entrySet()) {
                        printLine(out, entry.getKey() + "=" + entry.getValue());
                    }
                    return 0;
                }
                for (int i = 1; i < args.size(); i++) {
                    String arg = args.get(i);
                    int eq = arg.indexOf('=');
                    if (eq <= 0) {
                        printLine(err, "export: expected KEY=VALUE, got '" + arg + "'");
                        return 1;
                    }
                    env.put(arg.substring(0, eq), arg.substring(eq + 1));
                }
                return 0;

            case "unset":
                for (int i = 1; i < args.size(); i++) {
                    env.remove(args.get(i));
                }
                return 0;

            case "env":
                for (Map.Entry<String, String> entry : env.entrySet()) {
                    printLine(out, entry.getKey() + "=" + entry.getValue());
                }
                return 0;

            case "history":
                for (int i = 0; i < history.size(); i++) {
                    printLine(out, String.format("%4d  %s", i + 1, history.get(i)));
                }
                return 0;

            case "alias":
                if (args.size() == 1) {
                    for (Map.Entry<String, String> entry : aliases.entrySet()) {
                        printLine(out, "alias " + entry.getKey() + "='" + entry.getValue() + "'");
                    }
                    return 0;
                }
                for (int i = 1; i < args.size(); i++) {
                    String arg = args.get(i);
                    int eq = arg.indexOf('=');
                    if (eq <= 0) {
                        String val = aliases.get(arg);
                        if (val != null) {
                            printLine(out, "alias " + arg + "='" + val + "'");
                        } else {
                            printLine(err, "alias: " + arg + ": not found");
                            return 1;
                        }
                    } else {
                        aliases.put(arg.substring(0, eq), arg.substring(eq + 1));
                    }
                }
                return 0;

            case "unalias":
                for (int i = 1; i < args.size(); i++) {
                    aliases.remove(args.get(i));
                }
                return 0;

            case "type":
                if (args.size() < 2) {
                    printLine(err, "usage: type <command>");
                    return 1;
                }
                for (int i = 1; i < args.size(); i++) {
                    String name = args.get(i);
                    if (aliases.containsKey(name)) {
                        printLine(out, name + " is aliased to `" + aliases.get(name) + "`");
                    } else if (isBuiltin(name)) {
                        printLine(out, name + " is a mini-sh built-in (runs in-process)");
                    } else {
                        String found = findOnPath(name);
                        if (found != null) {
                            printLine(out, name + " is " + found + " (external binary via fork/exec)");
                        } else {
                            printLine(out, name + ": not found");
                            return 1;
                        }
                    }
                }
                return 0;

            case "clear":
                // Real ANSI sequence: ESC[2J (erase screen) + ESC[H (cursor home)
                out.write("\033[2J\033[H".getBytes(StandardCharsets.UTF_8));
                return 0;

            case "inspect": {
                if (args.size() < 2) {
                    printLine(err, "usage: inspect <command line>");
                    return 1;
                }
                String sample = String.join(" ", args.subList(1, args.size()));
                printLine(out, "Input    : " + sample);
                printLine(out, "Tokens   : " + CommandParser.tokenize(sample, env, lastExitCode));
                printLine(out, "Pipelines: " + CommandParser.parse(sample, env, lastExitCode));
                return 0;
            }

            case "ansi":
                printLine(out, "Live ANSI escape sequences rendered by YOUR terminal emulator:");
                printLine(out, "  \\033[1;31mBold Red\\033[0m    -> \033[1;31mBold Red\033[0m");
                printLine(out, "  \\033[1;32mBold Green\\033[0m  -> \033[1;32mBold Green\033[0m");
                printLine(out, "  \\033[4;34mUnderline\\033[0m   -> \033[4;34mUnderline\033[0m");
                printLine(out, "  \\033[7mInverse\\033[0m        -> \033[7mInverse\033[0m");
                printLine(out, "  Standard ANSI background palette (40-47):");
                StringBuilder bar = new StringBuilder("  ");
                for (int c = 30; c <= 37; c++) {
                    bar.append("\033[").append(c + 10).append("m   \033[0m");
                }
                printLine(out, bar.toString());
                return 0;

            case "help":
                printLine(out, "mini-sh built-ins (run inside the shell process):");
                printLine(out, "  pwd, cd [dir|-], echo [-n], export KEY=VAL, unset KEY, env");
                printLine(out, "  history, alias [k=v], unalias, type <cmd>, clear, exit [code]");
                printLine(out, "Learning commands:");
                printLine(out, "  inspect 'cmd'  - show tokenizer & AST (quote pipes/redirects!)");
                printLine(out, "  ansi           - print raw ANSI escape sequences & live output");
                printLine(out, "Features:");
                printLine(out, "  Pipes (|), Redirects (<, >, >>), Chains (;), Quotes (' \"), $VAR, $?, ~");
                printLine(out, "  Raw-mode line editing: Up/Down history, Left/Right cursor, Tab complete, Ctrl+L");
                return 0;

            case "exit":
                exitRequested = true;
                if (args.size() > 1) {
                    try {
                        return Integer.parseInt(args.get(1));
                    } catch (NumberFormatException e) {
                        printLine(err, "exit: numeric argument required: " + args.get(1));
                        return 2;
                    }
                }
                return lastExitCode;

            default:
                return 1;
        }
    }

    private Path resolvePath(String rawPath) {
        Path p = Paths.get(rawPath);
        if (!p.isAbsolute()) {
            p = cwd.resolve(p);
        }
        return p.normalize();
    }

    private String findOnPath(String name) {
        String pathEnv = env.getOrDefault("PATH", "");
        for (String dir : pathEnv.split(File.pathSeparator)) {
            if (dir.isEmpty()) {
                continue;
            }
            Path candidate = Paths.get(dir, name);
            if (Files.isExecutable(candidate) && !Files.isDirectory(candidate)) {
                return candidate.toString();
            }
        }
        return null;
    }

    private static void printLine(OutputStream out, String text) throws IOException {
        out.write((text + "\n").getBytes(StandardCharsets.UTF_8));
    }
}
