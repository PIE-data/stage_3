package es.ulpgc.piedata.worker.coord;

import es.ulpgc.piedata.worker.roles.Role;

/** Kinds of work stored in the {@code tasks} map (docs/COORDINATION.md §3). */
public enum TaskType {
    CRAWL("crawl", Role.CRAWL),
    INDEX("index", Role.INDEX);

    private final String id;
    private final Role role;

    TaskType(String id, Role role) {
        this.id = id;
        this.role = role;
    }

    /** Lower-case name stored in the task and used as key prefix. */
    public String id() {
        return id;
    }

    /** Role whose workers execute this type of task. */
    public Role role() {
        return role;
    }

    /** {@code crawl:1342}. */
    public String key(long bookId) {
        return id + ":" + bookId;
    }
}
