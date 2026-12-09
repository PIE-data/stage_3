package es.ulpgc.piedata.worker.roles;

import es.ulpgc.piedata.worker.WorkerConfig;
import es.ulpgc.piedata.worker.crawl.CrawlRole;
import es.ulpgc.piedata.worker.designa.LocalIndexRole;
import es.ulpgc.piedata.worker.designa.LocalSearchRole;
import es.ulpgc.piedata.worker.designb.DistributedIndexRole;
import es.ulpgc.piedata.worker.designb.DistributedSearchRole;

/**
 * Chooses the implementation of each role for the configured design. This is the single place
 * that issues #3, #4 and #5 edit to plug in their real roles.
 *
 * <ul>
 *   <li>crawl: distributed crawler (#3, same in both designs);</li>
 *   <li>index, search, design A: complete local index copies (#4, docs/INDEX.md §2);</li>
 *   <li>index, search, design B: distributed in-memory index (#5, docs/INDEX.md §3).</li>
 * </ul>
 */
public final class RoleFactory {

    private RoleFactory() {
    }

    public static RoleRunner create(Role role, WorkerConfig.Design design) {
        return switch (role) {
            case CRAWL -> new CrawlRole();
            case INDEX -> design == WorkerConfig.Design.B ? new DistributedIndexRole() : new LocalIndexRole();
            case SEARCH -> design == WorkerConfig.Design.B ? new DistributedSearchRole() : new LocalSearchRole();
        };
    }
}
