package com.practice.terminal;

import java.util.ArrayList;
import java.util.List;

/**
 * Streaming VT100 / ANSI escape-sequence parser (state machine).
 *
 * Terminal programs communicate formatting & cursor commands "in-band" inside the
 * exact same byte stream as normal text, using Escape sequences:
 *
 *   ESC [ <params> <finalChar>     (CSI = Control Sequence Introducer, where ESC = 0x1B)
 *
 * Examples:
 *   \033[31m         -> SGR: set foreground color to red
 *   \033[1;32m       -> SGR: bold + green
 *   \033[0m          -> SGR: reset all attributes
 *   \033[2;5H        -> CUP: move cursor to row 2, column 5 (1-based!)
 *   \033[2J          -> ED:  erase entire screen
 *   \033[K           -> EL:  erase from cursor to end of line
 *
 * Because OS pipes/PTYs/TCP can split a single escape sequence across two reads
 * (e.g., chunk 1 = "\033[3", chunk 2 = "1mHello"), this parser MUST be stateful!
 */
public final class AnsiParser {

    public enum State {
        GROUND,
        ESCAPE,
        CSI_ENTRY,
        CSI_PARAM
    }

    public interface Handler {
        void onPrint(char ch);

        void onExecute(char ctrl);

        void onCsiDispatch(char finalChar, int[] params, boolean hasParams);
    }

    private static final int MAX_PARAM_CHARS = 64;

    private final Handler handler;
    private State state = State.GROUND;
    private final StringBuilder paramBuffer = new StringBuilder();
    private boolean sawPrivateMarker = false;

    public AnsiParser(Handler handler) {
        this.handler = handler;
    }

    public State getState() {
        return state;
    }

    /** Feed any slice of text (even 1 character at a time!). */
    public void feed(String text) {
        for (int i = 0; i < text.length(); i++) {
            feed(text.charAt(i));
        }
    }

    /** Feed a single character into the state machine. */
    public void feed(char ch) {
        // ESC always starts a new escape sequence from any state (per VT100 spec)
        if (ch == '\033') {
            paramBuffer.setLength(0);
            sawPrivateMarker = false;
            state = State.ESCAPE;
            return;
        }

        switch (state) {
            case GROUND:
                handleGround(ch);
                break;
            case ESCAPE:
                handleEscape(ch);
                break;
            case CSI_ENTRY:
            case CSI_PARAM:
                handleCsi(ch);
                break;
            default:
                state = State.GROUND;
                break;
        }
    }

    private void handleGround(char ch) {
        if (isC0Control(ch)) {
            handler.onExecute(ch);
        } else {
            handler.onPrint(ch);
        }
    }

    private void handleEscape(char ch) {
        if (ch == '[') {
            // Standard CSI sequence: ESC [
            paramBuffer.setLength(0);
            sawPrivateMarker = false;
            state = State.CSI_ENTRY;
        } else {
            // Other 2-byte ESC sequences are ignored for simplicity in this mini emulator
            state = State.GROUND;
        }
    }

    private void handleCsi(char ch) {
        // C0 controls inside a CSI sequence still execute in real VT100 terminals
        if (isC0Control(ch)) {
            handler.onExecute(ch);
            return;
        }

        // Private mode prefix like '?' in ESC[?25l (hide cursor)
        if (state == State.CSI_ENTRY && (ch == '?' || ch == '>' || ch == '<' || ch == '=')) {
            sawPrivateMarker = true;
            state = State.CSI_PARAM;
            return;
        }

        // Digits and ';' accumulate numeric parameters
        if ((ch >= '0' && ch <= '9') || ch == ';') {
            if (paramBuffer.length() < MAX_PARAM_CHARS) {
                paramBuffer.append(ch);
            }
            state = State.CSI_PARAM;
            return;
        }

        // Final byte (0x40..0x7E, i.e., '@' through '~') terminates the CSI sequence
        if (ch >= 0x40 && ch <= 0x7E) {
            if (!sawPrivateMarker) {
                dispatchCsi(ch);
            }
            paramBuffer.setLength(0);
            sawPrivateMarker = false;
            state = State.GROUND;
            return;
        }

        // Unexpected byte: abort sequence safely back to GROUND
        paramBuffer.setLength(0);
        sawPrivateMarker = false;
        state = State.GROUND;
    }

    private void dispatchCsi(char finalChar) {
        if (paramBuffer.length() == 0) {
            handler.onCsiDispatch(finalChar, new int[0], false);
            return;
        }

        String raw = paramBuffer.toString();
        String[] parts = raw.split(";", -1);
        List<Integer> values = new ArrayList<>(parts.length);
        for (String part : parts) {
            if (part.isEmpty()) {
                values.add(0);
            } else {
                try {
                    values.add(Integer.parseInt(part));
                } catch (NumberFormatException e) {
                    values.add(0);
                }
            }
        }
        int[] params = new int[values.size()];
        for (int i = 0; i < values.size(); i++) {
            params[i] = values.get(i);
        }
        handler.onCsiDispatch(finalChar, params, true);
    }

    private static boolean isC0Control(char ch) {
        return ch < 0x20 || ch == 0x7F;
    }
}
