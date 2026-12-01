package es.ulpgc.piedata.worker.roles;

import es.ulpgc.piedata.worker.WorkerContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

/**
 * Stand-in used until the owning issue implements the role. It does no work and is always ready,
 * so the skeleton can be deployed, discovered and routed end to end before the real roles exist.
 */
public final class PlaceholderRole implements RoleRunner {

    private static final Logger LOG = LoggerFactory.getLogger(PlaceholderRole.class);

    private final Role role;

    public PlaceholderRole(Role role) {
        this.role = role;
    }

    @Override
    public Role role() {
        return role;
    }

    @Override
    public void start(WorkerContext context) {
        LOG.info("role {} started as placeholder (implemented by issue #{}), design {}",
                role.id(), role.ownerIssue(), context.config().design());
    }

    @Override
    public Optional<String> notReadyReason() {
        return Optional.empty();
    }

    @Override
    public Map<String, Object> status() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("implemented", false);
        m.put("owner_issue", role.ownerIssue());
        return m;
    }

    @Override
    public void close() {
        LOG.info("role {} stopped", role.id());
    }
}
