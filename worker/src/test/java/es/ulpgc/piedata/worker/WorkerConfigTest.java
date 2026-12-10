package es.ulpgc.piedata.worker;

import es.ulpgc.piedata.common.config.AppConfig;
import es.ulpgc.piedata.common.config.ConfigException;
import es.ulpgc.piedata.worker.roles.Role;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WorkerConfigTest {

    private static WorkerConfig load(Map<String, String> env) {
        return WorkerConfig.from(AppConfig.load(WorkerConfig.DEFAULTS, env, new Properties()));
    }

    @Test
    void defaultsRunEveryRoleWithGeneratedIdentity() {
        WorkerConfig a = load(Map.of());
        WorkerConfig b = load(Map.of());
        assertEquals(Set.of(Role.CRAWL, Role.INDEX, Role.SEARCH), a.roles());
        assertEquals(WorkerConfig.Design.A, a.design());
        assertFalse(a.nodeId().isBlank());
        assertNotEquals(a.workerId(), b.workerId(), "every start is a new worker");
        assertEquals(List.of("127.0.0.1"), a.hzMembers());
    }

    @Test
    void rolesAndIdentityComeFromEnvironmentWithoutCodeChanges() {
        WorkerConfig c = load(Map.of(
                "WORKER_ROLES", " Search , crawl ",
                "NODE_ID", "lab-pc-02",
                "WORKER_ID", "w-7",
                "DESIGN", "b",
                "HZ_MEMBERS", "192.168.1.10, 192.168.1.11:5702",
                "ADVERTISE_HOST", "192.168.1.11"));
        assertEquals(Set.of(Role.CRAWL, Role.SEARCH), c.roles());
        assertEquals("crawl,search", c.rolesText(), "fixed order, lower case");
        assertEquals("lab-pc-02", c.nodeId());
        assertEquals("w-7", c.workerId());
        assertEquals(WorkerConfig.Design.B, c.design());
        assertEquals(List.of("192.168.1.10", "192.168.1.11:5702"), c.hzMembers());
        assertEquals("192.168.1.11", c.hzInterface(), "hazelcast announces the advertised host by default");
    }

    @Test
    void rejectsUnknownOrMissingRolesAndDesigns() {
        ConfigException e = assertThrows(ConfigException.class, () -> load(Map.of("WORKER_ROLES", "crawl,ingest")));
        assertTrue(e.getMessage().contains("ingest"));
        assertThrows(ConfigException.class, () -> load(Map.of("WORKER_ROLES", " , ")));
        assertThrows(ConfigException.class, () -> load(Map.of("DESIGN", "C")));
        assertThrows(ConfigException.class, () -> load(Map.of("SERVER_PORT", "70000")));
    }

    @Test
    void backupCountIsConfigurableForEveryMap() {
        WorkerConfig defaults = load(Map.of());
        assertEquals(1, defaults.hzBackupCount());
        WorkerConfig two = load(Map.of("HZ_BACKUP_COUNT", "2"));
        assertEquals(2, two.hzBackupCount());
        com.hazelcast.config.Config hz = es.ulpgc.piedata.worker.cluster.ClusterNode.config(two);
        for (String map : List.of("tasks", "documents", "jobs", "index.postings", "index.bookterms",
                "index.manifest", "index.deltas", "index.applied")) {
            assertEquals(2, hz.getMapConfig(map).getBackupCount(), map);
            assertEquals(0, hz.getMapConfig(map).getAsyncBackupCount(), map);
        }
        assertThrows(ConfigException.class, () -> load(Map.of("HZ_BACKUP_COUNT", "0")));
        assertThrows(ConfigException.class, () -> load(Map.of("HZ_BACKUP_COUNT", "7")));
    }
}
