package es.ulpgc.piedata.worker.roles;

import es.ulpgc.piedata.common.config.ConfigException;

import java.util.Arrays;
import java.util.Locale;

/** The three application tasks every worker can perform (brief section 2.2). */
public enum Role {
    CRAWL("crawl", 3),
    INDEX("index", 4),
    SEARCH("search", 4);

    private final String id;
    private final int ownerIssue;

    Role(String id, int ownerIssue) {
        this.id = id;
        this.ownerIssue = ownerIssue;
    }

    /** Lower-case name used in configuration, logs and Consul tags. */
    public String id() {
        return id;
    }

    /** Issue that implements the real role (the design B index/search part is #5). */
    public int ownerIssue() {
        return ownerIssue;
    }

    public static Role parse(String name) {
        String n = name.trim().toLowerCase(Locale.ROOT);
        for (Role r : values()) {
            if (r.id.equals(n)) {
                return r;
            }
        }
        throw new ConfigException("unknown role '" + name + "', expected one of " + names());
    }

    public static String names() {
        return Arrays.toString(Arrays.stream(values()).map(Role::id).toArray());
    }
}
