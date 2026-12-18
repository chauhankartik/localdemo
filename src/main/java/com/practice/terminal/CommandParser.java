package com.practice.terminal;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Hand-written shell lexer, variable expander, and pipeline parser.
 *
 * Converts a raw command line string like:
 *
 *   echo "hello $USER" | tr a-z A-Z > out.txt ; echo "done ($?)"
 *
 * into structured AST objects:
 *   List<Pipeline>  (separated by ';')
 *     -> Pipeline = List<SimpleCommand>  (separated by '|')
 *        -> SimpleCommand = args + stdinFile + stdoutFile + appendStdout
 *
 * Supports:
 *   - Single quotes '...'  (literal, NO $VAR expansion)
 *   - Double quotes "..."  (preserves spaces, ALLOWS $VAR expansion)
 *   - Backslash escapes \x
 *   - Variable expansion: $VAR, ${VAR}, $? (last exit code)
 *   - Tilde expansion: ~ and ~/... at start of a word
 *   - Operators: |  >  >>  <  ;
 */
public final class CommandParser {

    public static final class SimpleCommand {
        public final List<String> args;
        public final String stdinFile;
        public final String stdoutFile;
        public final boolean appendStdout;

        public SimpleCommand(List<String> args, String stdinFile, String stdoutFile, boolean appendStdout) {
            this.args = args;
            this.stdinFile = stdinFile;
            this.stdoutFile = stdoutFile;
            this.appendStdout = appendStdout;
        }

        @Override
        public String toString() {
            StringBuilder sb = new StringBuilder();
            sb.append("SimpleCommand{args=").append(args);
            if (stdinFile != null) {
                sb.append(", stdin='").append(stdinFile).append('\'');
            }
            if (stdoutFile != null) {
                sb.append(", stdout='").append(stdoutFile).append('\'')
                        .append(appendStdout ? " (append)" : " (truncate)");
            }
            sb.append('}');
            return sb.toString();
        }
    }

    public static final class Pipeline {
        public final List<SimpleCommand> commands;

        public Pipeline(List<SimpleCommand> commands) {
            this.commands = commands;
        }

        @Override
        public String toString() {
            return "Pipeline" + commands;
        }
    }

    private enum TokenType {
        WORD,
        PIPE,      // |
        REDIR_IN,  // <
        REDIR_OUT, // >
        REDIR_APP, // >>
        SEMI       // ;
    }

    public static final class Token {
        public final TokenType type;
        public final String value;

        Token(TokenType type, String value) {
            this.type = type;
            this.value = value;
        }

        @Override
        public String toString() {
            return type == TokenType.WORD ? "WORD(\"" + value + "\")" : type.name();
        }
    }

    private CommandParser() {
    }

    /** Expose tokenization so learners can inspect how quoting & expansion work. */
    public static List<Token> tokenize(String input, Map<String, String> env, int lastExitCode) {
        List<Token> tokens = new ArrayList<>();
        int n = input.length();
        int i = 0;

        while (i < n) {
            char c = input.charAt(i);

            // Skip whitespace
            if (Character.isWhitespace(c)) {
                i++;
                continue;
            }

            // Comment outside quotes
            if (c == '#') {
                break;
            }

            // Operators
            if (c == '|') {
                tokens.add(new Token(TokenType.PIPE, "|"));
                i++;
                continue;
            }
            if (c == ';') {
                tokens.add(new Token(TokenType.SEMI, ";"));
                i++;
                continue;
            }
            if (c == '<') {
                tokens.add(new Token(TokenType.REDIR_IN, "<"));
                i++;
                continue;
            }
            if (c == '>') {
                if (i + 1 < n && input.charAt(i + 1) == '>') {
                    tokens.add(new Token(TokenType.REDIR_APP, ">>"));
                    i += 2;
                } else {
                    tokens.add(new Token(TokenType.REDIR_OUT, ">"));
                    i++;
                }
                continue;
            }

            // Read a word (may contain adjacent quoted & unquoted segments like foo"bar baz"$X)
            StringBuilder word = new StringBuilder();
            boolean startsWithUnquotedTilde = (c == '~');
            boolean sawTildeQuoted = false;
            int wordStart = i;

            while (i < n) {
                c = input.charAt(i);
                if (Character.isWhitespace(c) || c == '|' || c == ';' || c == '<' || c == '>') {
                    break;
                }

                if (c == '\'') {
                    if (i == wordStart) {
                        sawTildeQuoted = true;
                    }
                    // Single quotes: everything is literal until the closing '
                    i++;
                    int close = input.indexOf('\'', i);
                    if (close == -1) {
                        throw new IllegalArgumentException("Syntax error: unclosed single quote");
                    }
                    word.append(input, i, close);
                    i = close + 1;
                } else if (c == '"') {
                    if (i == wordStart) {
                        sawTildeQuoted = true;
                    }
                    // Double quotes: spaces preserved, backslash escapes limited chars, $VAR expands
                    i++;
                    boolean closed = false;
                    while (i < n) {
                        char qc = input.charAt(i);
                        if (qc == '"') {
                            i++;
                            closed = true;
                            break;
                        } else if (qc == '\\' && i + 1 < n) {
                            char next = input.charAt(i + 1);
                            if (next == '"' || next == '\\' || next == '$' || next == '`') {
                                word.append(next);
                                i += 2;
                            } else {
                                word.append(qc);
                                i++;
                            }
                        } else if (qc == '$') {
                            i = expandVariable(input, i, word, env, lastExitCode);
                        } else {
                            word.append(qc);
                            i++;
                        }
                    }
                    if (!closed) {
                        throw new IllegalArgumentException("Syntax error: unclosed double quote");
                    }
                } else if (c == '\\') {
                    if (i == wordStart) {
                        sawTildeQuoted = true;
                    }
                    if (i + 1 < n) {
                        word.append(input.charAt(i + 1));
                        i += 2;
                    } else {
                        throw new IllegalArgumentException("Syntax error: trailing backslash");
                    }
                } else if (c == '$') {
                    i = expandVariable(input, i, word, env, lastExitCode);
                } else {
                    word.append(c);
                    i++;
                }
            }

            String value = word.toString();
            if (startsWithUnquotedTilde && !sawTildeQuoted) {
                String home = env.getOrDefault("HOME", System.getProperty("user.home", "/"));
                if (value.equals("~")) {
                    value = home;
                } else if (value.startsWith("~/")) {
                    value = home + value.substring(1);
                }
            }
            tokens.add(new Token(TokenType.WORD, value));
        }

        return tokens;
    }

    /** Parse a full command line into a sequence of pipelines separated by ';'. */
    public static List<Pipeline> parse(String input, Map<String, String> env, int lastExitCode) {
        List<Token> tokens = tokenize(input, env, lastExitCode);
        List<Pipeline> pipelines = new ArrayList<>();

        List<SimpleCommand> currentPipeline = new ArrayList<>();
        List<String> args = new ArrayList<>();
        String stdinFile = null;
        String stdoutFile = null;
        boolean appendStdout = false;

        int i = 0;
        while (i < tokens.size()) {
            Token tok = tokens.get(i);
            switch (tok.type) {
                case WORD:
                    args.add(tok.value);
                    i++;
                    break;
                case REDIR_IN:
                    if (i + 1 >= tokens.size() || tokens.get(i + 1).type != TokenType.WORD) {
                        throw new IllegalArgumentException("Syntax error: expected filename after '<'");
                    }
                    stdinFile = tokens.get(i + 1).value;
                    i += 2;
                    break;
                case REDIR_OUT:
                case REDIR_APP:
                    if (i + 1 >= tokens.size() || tokens.get(i + 1).type != TokenType.WORD) {
                        throw new IllegalArgumentException("Syntax error: expected filename after '" + tok.value + "'");
                    }
                    stdoutFile = tokens.get(i + 1).value;
                    appendStdout = (tok.type == TokenType.REDIR_APP);
                    i += 2;
                    break;
                case PIPE:
                    if (args.isEmpty()) {
                        throw new IllegalArgumentException("Syntax error: empty command before '|'");
                    }
                    currentPipeline.add(new SimpleCommand(args, stdinFile, stdoutFile, appendStdout));
                    args = new ArrayList<>();
                    stdinFile = null;
                    stdoutFile = null;
                    appendStdout = false;
                    if (i + 1 >= tokens.size() || tokens.get(i + 1).type == TokenType.PIPE
                            || tokens.get(i + 1).type == TokenType.SEMI) {
                        throw new IllegalArgumentException("Syntax error: expected command after '|'");
                    }
                    i++;
                    break;
                case SEMI:
                    if (!args.isEmpty()) {
                        currentPipeline.add(new SimpleCommand(args, stdinFile, stdoutFile, appendStdout));
                        args = new ArrayList<>();
                        stdinFile = null;
                        stdoutFile = null;
                        appendStdout = false;
                    }
                    if (!currentPipeline.isEmpty()) {
                        pipelines.add(new Pipeline(currentPipeline));
                        currentPipeline = new ArrayList<>();
                    }
                    i++;
                    break;
                default:
                    i++;
                    break;
            }
        }

        if (!args.isEmpty() || stdinFile != null || stdoutFile != null) {
            if (args.isEmpty()) {
                throw new IllegalArgumentException("Syntax error: redirection with no command");
            }
            currentPipeline.add(new SimpleCommand(args, stdinFile, stdoutFile, appendStdout));
        }
        if (!currentPipeline.isEmpty()) {
            pipelines.add(new Pipeline(currentPipeline));
        }
        return pipelines;
    }

    /** Expands $?, ${NAME}, or $NAME starting at index dollarIndex. Returns the next index. */
    private static int expandVariable(
            String input, int dollarIndex, StringBuilder out, Map<String, String> env, int lastExitCode) {
        int n = input.length();
        int i = dollarIndex + 1;
        if (i >= n) {
            out.append('$');
            return i;
        }

        char next = input.charAt(i);
        if (next == '?') {
            out.append(lastExitCode);
            return i + 1;
        }

        if (next == '{') {
            int close = input.indexOf('}', i + 1);
            if (close == -1) {
                throw new IllegalArgumentException("Syntax error: unclosed ${...}");
            }
            String name = input.substring(i + 1, close);
            if (name.equals("?")) {
                out.append(lastExitCode);
            } else {
                out.append(env.getOrDefault(name, ""));
            }
            return close + 1;
        }

        if (Character.isLetter(next) || next == '_') {
            int start = i;
            while (i < n && (Character.isLetterOrDigit(input.charAt(i)) || input.charAt(i) == '_')) {
                i++;
            }
            String name = input.substring(start, i);
            out.append(env.getOrDefault(name, ""));
            return i;
        }

        // Literal '$' (e.g., "$ " or "$5")
        out.append('$');
        return i;
    }
}
