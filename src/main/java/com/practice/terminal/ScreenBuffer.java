package com.practice.terminal;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;

/**
 * In-memory terminal screen buffer (rows x cols grid of TerminalCell) plus scrollback history.
 *
 * Implements AnsiParser.Handler so you can feed raw stdout bytes containing text and
 * ANSI/VT100 escape sequences directly into the screen:
 *
 *   AnsiParser parser = new AnsiParser(screen);
 *   parser.feed("\033[1;32mHello\033[0m\r\n");
 */
public final class ScreenBuffer implements AnsiParser.Handler {

    private static final int TAB_WIDTH = 8;
    private static final int DEFAULT_MAX_SCROLLBACK = 500;

    private final int rows;
    private final int cols;
    private final int maxScrollback;
    private final TerminalCell[][] grid;
    private final Deque<String> scrollback = new ArrayDeque<>();

    private int cursorRow = 0;
    private int cursorCol = 0;

    // Active SGR (Select Graphic Rendition) drawing style
    private int currentFg = TerminalCell.DEFAULT_COLOR;
    private int currentBg = TerminalCell.DEFAULT_COLOR;
    private boolean currentBold = false;
    private boolean currentUnderline = false;
    private boolean currentInverse = false;

    public ScreenBuffer(int rows, int cols) {
        this(rows, cols, DEFAULT_MAX_SCROLLBACK);
    }

    public ScreenBuffer(int rows, int cols, int maxScrollback) {
        if (rows <= 0 || cols <= 0) {
            throw new IllegalArgumentException("rows and cols must be positive");
        }
        this.rows = rows;
        this.cols = cols;
        this.maxScrollback = maxScrollback;
        this.grid = new TerminalCell[rows][cols];
        for (int r = 0; r < rows; r++) {
            for (int c = 0; c < cols; c++) {
                grid[r][c] = new TerminalCell();
            }
        }
    }

    public int getRows() {
        return rows;
    }

    public int getCols() {
        return cols;
    }

    public int getCursorRow() {
        return cursorRow;
    }

    public int getCursorCol() {
        return cursorCol;
    }

    public TerminalCell getCell(int row, int col) {
        return grid[row][col];
    }

    public List<String> getScrollback() {
        return new ArrayList<>(scrollback);
    }

    @Override
    public void onPrint(char ch) {
        if (cursorCol >= cols) {
            // Soft wrap to the start of the next line
            cursorCol = 0;
            lineFeed();
        }
        grid[cursorRow][cursorCol].set(
                ch, currentFg, currentBg, currentBold, currentUnderline, currentInverse);
        cursorCol++;
    }

    @Override
    public void onExecute(char ctrl) {
        switch (ctrl) {
            case '\n': // LF: move down one line (scroll at bottom)
                lineFeed();
                break;
            case '\r': // CR: move cursor to column 0
                cursorCol = 0;
                break;
            case '\b': // BS: step left by one column (does not erase by itself!)
                if (cursorCol > 0) {
                    cursorCol--;
                }
                break;
            case '\t': // HT: advance to next tab stop (multiple of 8)
                int nextStop = ((cursorCol / TAB_WIDTH) + 1) * TAB_WIDTH;
                cursorCol = Math.min(nextStop, cols - 1);
                break;
            default:
                // Ignore BEL (0x07) and other unhandled C0 controls
                break;
        }
    }

    @Override
    public void onCsiDispatch(char finalChar, int[] params, boolean hasParams) {
        switch (finalChar) {
            case 'A': // CUU: cursor up
                cursorRow = clamp(cursorRow - firstOrDefault(params, hasParams, 1), 0, rows - 1);
                break;
            case 'B': // CUD: cursor down
                cursorRow = clamp(cursorRow + firstOrDefault(params, hasParams, 1), 0, rows - 1);
                break;
            case 'C': // CUF: cursor forward (right)
                cursorCol = clamp(cursorCol + firstOrDefault(params, hasParams, 1), 0, cols - 1);
                break;
            case 'D': // CUB: cursor back (left)
                cursorCol = clamp(cursorCol - firstOrDefault(params, hasParams, 1), 0, cols - 1);
                break;
            case 'G': // CHA: cursor horizontal absolute (1-based column)
                cursorCol = clamp(firstOrDefault(params, hasParams, 1) - 1, 0, cols - 1);
                break;
            case 'H': // CUP: cursor position (1-based row;col)
            case 'f':
                int targetRow = hasParams && params.length >= 1 && params[0] > 0 ? params[0] : 1;
                int targetCol = hasParams && params.length >= 2 && params[1] > 0 ? params[1] : 1;
                cursorRow = clamp(targetRow - 1, 0, rows - 1);
                cursorCol = clamp(targetCol - 1, 0, cols - 1);
                break;
            case 'J': // ED: erase display
                eraseDisplay(hasParams ? params[0] : 0);
                break;
            case 'K': // EL: erase line
                eraseLine(hasParams ? params[0] : 0);
                break;
            case 'm': // SGR: Select Graphic Rendition (colors & text attributes)
                applySgr(params, hasParams);
                break;
            default:
                // Unsupported CSI sequences are safely ignored
                break;
        }
    }

    public void clearAll() {
        eraseDisplay(2);
        cursorRow = 0;
        cursorCol = 0;
    }

    private void lineFeed() {
        if (cursorRow < rows - 1) {
            cursorRow++;
        } else {
            scrollUp();
        }
    }

    private void scrollUp() {
        // Save the top row into scrollback history before overwriting it
        scrollback.addLast(rowToString(0).stripTrailing());
        while (scrollback.size() > maxScrollback) {
            scrollback.removeFirst();
        }

        for (int r = 1; r < rows; r++) {
            for (int c = 0; c < cols; c++) {
                grid[r - 1][c].copyFrom(grid[r][c]);
            }
        }
        for (int c = 0; c < cols; c++) {
            grid[rows - 1][c].reset();
        }
    }

    private void eraseDisplay(int mode) {
        if (mode == 2) {
            for (int r = 0; r < rows; r++) {
                clearRow(r, 0, cols);
            }
        } else if (mode == 0) {
            // Cursor to end of screen
            clearRow(cursorRow, cursorCol, cols);
            for (int r = cursorRow + 1; r < rows; r++) {
                clearRow(r, 0, cols);
            }
        } else if (mode == 1) {
            // Start of screen to cursor
            for (int r = 0; r < cursorRow; r++) {
                clearRow(r, 0, cols);
            }
            clearRow(cursorRow, 0, Math.min(cursorCol + 1, cols));
        }
    }

    private void eraseLine(int mode) {
        if (mode == 2) {
            clearRow(cursorRow, 0, cols);
        } else if (mode == 0) {
            clearRow(cursorRow, cursorCol, cols);
        } else if (mode == 1) {
            clearRow(cursorRow, 0, Math.min(cursorCol + 1, cols));
        }
    }

    private void clearRow(int row, int startCol, int endColExclusive) {
        for (int c = startCol; c < endColExclusive; c++) {
            grid[row][c].reset();
        }
    }

    private void applySgr(int[] params, boolean hasParams) {
        if (!hasParams || params.length == 0) {
            resetStyle();
            return;
        }
        for (int code : params) {
            if (code == 0) {
                resetStyle();
            } else if (code == 1) {
                currentBold = true;
            } else if (code == 4) {
                currentUnderline = true;
            } else if (code == 7) {
                currentInverse = true;
            } else if (code == 22) {
                currentBold = false;
            } else if (code == 24) {
                currentUnderline = false;
            } else if (code == 27) {
                currentInverse = false;
            } else if ((code >= 30 && code <= 37) || (code >= 90 && code <= 97)) {
                currentFg = code;
            } else if (code == 39) {
                currentFg = TerminalCell.DEFAULT_COLOR;
            } else if ((code >= 40 && code <= 47) || (code >= 100 && code <= 107)) {
                currentBg = code;
            } else if (code == 49) {
                currentBg = TerminalCell.DEFAULT_COLOR;
            }
        }
    }

    private void resetStyle() {
        currentFg = TerminalCell.DEFAULT_COLOR;
        currentBg = TerminalCell.DEFAULT_COLOR;
        currentBold = false;
        currentUnderline = false;
        currentInverse = false;
    }

    public String rowToString(int row) {
        StringBuilder sb = new StringBuilder(cols);
        for (int c = 0; c < cols; c++) {
            sb.append(grid[row][c].getCh());
        }
        return sb.toString();
    }

    /** Returns a box-framed plain-text snapshot of the screen grid and cursor position. */
    public String renderPlainBox() {
        StringBuilder sb = new StringBuilder();
        String border = "+" + "-".repeat(cols) + "+";
        sb.append(border).append('\n');
        for (int r = 0; r < rows; r++) {
            sb.append('|').append(rowToString(r)).append("|\n");
        }
        sb.append(border);
        sb.append(String.format("  cursor=(row=%d, col=%d)  scrollback=%d",
                cursorRow, cursorCol, scrollback.size()));
        return sb.toString();
    }

    /** Returns a summary of every styled cell currently on the grid (for inspection). */
    public List<String> inspectStyledRuns() {
        List<String> runs = new ArrayList<>();
        for (int r = 0; r < rows; r++) {
            int c = 0;
            while (c < cols) {
                TerminalCell cell = grid[r][c];
                if (!cell.hasStyle()) {
                    c++;
                    continue;
                }
                String style = cell.styleSummary();
                StringBuilder text = new StringBuilder();
                int startCol = c;
                while (c < cols && grid[r][c].hasStyle() && grid[r][c].styleSummary().equals(style)) {
                    text.append(grid[r][c].getCh());
                    c++;
                }
                runs.add(String.format("row=%d col=%d..%d [%s] \"%s\"",
                        r, startCol, c - 1, style, text.toString()));
            }
        }
        return runs;
    }

    private static int firstOrDefault(int[] params, boolean hasParams, int defaultVal) {
        if (!hasParams || params.length == 0 || params[0] == 0) {
            return defaultVal;
        }
        return params[0];
    }

    private static int clamp(int value, int min, int max) {
        return Math.max(min, Math.min(max, value));
    }
}
