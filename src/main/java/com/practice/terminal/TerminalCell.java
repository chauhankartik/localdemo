package com.practice.terminal;

/**
 * A single cell in the terminal emulator's screen grid.
 *
 * A real terminal emulator (xterm, Alacritty, iTerm2, GNOME Terminal) does NOT store
 * screen output as one giant String. It stores a 2D matrix of cells, where each cell
 * holds a character plus its visual attributes (colors, bold, underline, inverse).
 */
public final class TerminalCell {

    public static final int DEFAULT_COLOR = -1;

    private char ch;
    private int fgColor;
    private int bgColor;
    private boolean bold;
    private boolean underline;
    private boolean inverse;

    public TerminalCell() {
        reset();
    }

    public void reset() {
        this.ch = ' ';
        this.fgColor = DEFAULT_COLOR;
        this.bgColor = DEFAULT_COLOR;
        this.bold = false;
        this.underline = false;
        this.inverse = false;
    }

    public void set(char ch, int fgColor, int bgColor, boolean bold, boolean underline, boolean inverse) {
        this.ch = ch;
        this.fgColor = fgColor;
        this.bgColor = bgColor;
        this.bold = bold;
        this.underline = underline;
        this.inverse = inverse;
    }

    public void copyFrom(TerminalCell other) {
        this.ch = other.ch;
        this.fgColor = other.fgColor;
        this.bgColor = other.bgColor;
        this.bold = other.bold;
        this.underline = other.underline;
        this.inverse = other.inverse;
    }

    public char getCh() {
        return ch;
    }

    public int getFgColor() {
        return fgColor;
    }

    public int getBgColor() {
        return bgColor;
    }

    public boolean isBold() {
        return bold;
    }

    public boolean isUnderline() {
        return underline;
    }

    public boolean isInverse() {
        return inverse;
    }

    public boolean hasStyle() {
        return fgColor != DEFAULT_COLOR
                || bgColor != DEFAULT_COLOR
                || bold
                || underline
                || inverse;
    }

    public String styleSummary() {
        StringBuilder sb = new StringBuilder();
        if (bold) {
            sb.append("bold ");
        }
        if (underline) {
            sb.append("underline ");
        }
        if (inverse) {
            sb.append("inverse ");
        }
        if (fgColor != DEFAULT_COLOR) {
            sb.append("fg=").append(fgColor).append(' ');
        }
        if (bgColor != DEFAULT_COLOR) {
            sb.append("bg=").append(bgColor).append(' ');
        }
        return sb.toString().trim();
    }
}
