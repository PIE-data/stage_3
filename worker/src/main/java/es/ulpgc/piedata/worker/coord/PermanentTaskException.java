package es.ulpgc.piedata.worker.coord;

/** A task failure that retrying cannot fix: the task goes straight to FAILED with this reason. */
public class PermanentTaskException extends Exception {

    private final String code;

    /** @param code short reason code, e.g. {@code NOT_FOUND}, {@code MARKERS_NOT_FOUND} (Stage 2 failed_books codes) */
    public PermanentTaskException(String code, String message) {
        super(message);
        this.code = code;
    }

    public String code() {
        return code;
    }
}
