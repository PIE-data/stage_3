package es.ulpgc.piedata.worker.roles;

import es.ulpgc.piedata.worker.WorkerConfig;

/**
 * Chooses the implementation of each role for the configured design. This is the single place
 * that issues #3, #4 and #5 edit to plug in their real roles, for example:
 * <pre>
 *   case INDEX -&gt; design == Design.A ? new LocalCopyIndexRole() : new DistributedIndexRole();
 * </pre>
 */
public final class RoleFactory {

    private RoleFactory() {
    }

    public static RoleRunner create(Role role, WorkerConfig.Design design) {
        return switch (role) {
            case CRAWL, INDEX, SEARCH -> new PlaceholderRole(role);
        };
    }
}
