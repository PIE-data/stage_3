package es.ulpgc.piedata.worker.cluster;

import com.hazelcast.cluster.Member;
import com.hazelcast.config.Config;
import com.hazelcast.config.IndexConfig;
import com.hazelcast.config.InMemoryFormat;
import com.hazelcast.config.IndexType;
import com.hazelcast.config.JoinConfig;
import com.hazelcast.config.MapConfig;
import com.hazelcast.config.MergePolicyConfig;
import com.hazelcast.config.NetworkConfig;
import com.hazelcast.config.ReplicatedMapConfig;
import com.hazelcast.spi.merge.LatestUpdateMergePolicy;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.core.LifecycleEvent;
import es.ulpgc.piedata.worker.WorkerConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The Hazelcast member embedded in every worker (docs/COORDINATION.md section 2).
 *
 * <p>Discovery is an explicit TCP-IP member list ({@code hz.members}); multicast is disabled
 * because many networks (laboratory LANs, Wi-Fi, WSL) drop it. Each member publishes its node, worker and roles
 * as member attributes, so any member can tell which machine and process holds a partition or
 * runs a task.
 */
public final class ClusterNode {

    private static final Logger LOG = LoggerFactory.getLogger(ClusterNode.class);

    public static final String ATTR_NODE = "node_id";
    public static final String ATTR_WORKER = "worker_id";
    public static final String ATTR_ROLES = "roles";
    public static final String ATTR_HTTP = "http";

    private ClusterNode() {
    }

    public static Config config(WorkerConfig c) {
        Config config = new Config();
        config.setClusterName(c.clusterName());
        config.setInstanceName("worker-" + c.workerId());
        // Hazelcast logs through SLF4J, so its lines are JSON with node_id/worker_id too.
        config.setProperty("hazelcast.logging.type", "slf4j");
        config.setProperty("hazelcast.phone.home.enabled", "false");
        // The worker closes Hazelcast itself, after the HTTP server and the roles.
        config.setProperty("hazelcast.shutdownhook.enabled", "false");
        config.setProperty("hazelcast.wait.seconds.before.join", String.valueOf(c.hzJoinWaitSeconds()));
        // A member listed without port is tried on hz.port .. hz.port + this count - 1
        // (Hazelcast default: 3 ports), so several workers per machine find each other.
        config.setProperty("hazelcast.tcp.join.port.try.count", String.valueOf(c.hzPortCount()));

        NetworkConfig net = config.getNetworkConfig();
        net.setPort(c.hzPort());
        net.setPortAutoIncrement(c.hzPortCount() > 1);
        net.setPortCount(c.hzPortCount());
        net.setPublicAddress(c.hzInterface());
        net.getInterfaces().setEnabled(false);

        JoinConfig join = net.getJoin();
        join.getMulticastConfig().setEnabled(false);
        join.getAutoDetectionConfig().setEnabled(false);
        join.getTcpIpConfig().setEnabled(true).setMembers(new ArrayList<>(c.hzMembers()));

        // Coordination maps (docs/COORDINATION.md): hz.backup.count synchronous backups on other
        // members (1 by default), and after a split brain the most recently updated copy wins.
        int backups = c.hzBackupCount();
        config.addMapConfig(coordinationMap("tasks", backups)
                .addIndexConfig(new IndexConfig(IndexType.HASH, "state"))
                .addIndexConfig(new IndexConfig(IndexType.HASH, "type"))
                .addIndexConfig(new IndexConfig(IndexType.HASH, "jobId")));
        config.addMapConfig(coordinationMap("documents", backups));
        config.addMapConfig(coordinationMap("jobs", backups));

        // Design B index (docs/INDEX.md §3). Postings in OBJECT format: EntryProcessors update a
        // term's postings in place instead of deserialising and re-serialising them every time.
        config.addMapConfig(new MapConfig("index.postings").setBackupCount(backups).setAsyncBackupCount(0)
                .setInMemoryFormat(InMemoryFormat.OBJECT));
        config.addMapConfig(new MapConfig("index.bookterms").setBackupCount(backups).setAsyncBackupCount(0));
        config.addMapConfig(new MapConfig("index.manifest").setBackupCount(backups).setAsyncBackupCount(0));
        // Synchronous fill-up so a newly joined worker has the full visible-book table before
        // serving searches (docs/INDEX.md §3.4).
        config.addReplicatedMapConfig(new ReplicatedMapConfig("index.visible").setAsyncFillup(false));
        config.addMapConfig(new MapConfig("index.deltas").setBackupCount(backups).setAsyncBackupCount(0));
        config.addMapConfig(new MapConfig("index.applied").setBackupCount(backups).setAsyncBackupCount(0));

        config.getMemberAttributeConfig()
                .setAttribute(ATTR_NODE, c.nodeId())
                .setAttribute(ATTR_WORKER, c.workerId())
                .setAttribute(ATTR_ROLES, c.rolesText())
                .setAttribute(ATTR_HTTP, c.advertiseHost() + ":" + c.httpPort());
        return config;
    }

    static MapConfig coordinationMap(String name, int backups) {
        return new MapConfig(name)
                .setBackupCount(backups)
                .setAsyncBackupCount(0)
                .setPerEntryStatsEnabled(true)   // needed by LatestUpdateMergePolicy
                .setMergePolicyConfig(new MergePolicyConfig(LatestUpdateMergePolicy.class.getName(),
                        MergePolicyConfig.DEFAULT_BATCH_SIZE));
    }

    public static HazelcastInstance start(WorkerConfig c) {
        HazelcastInstance hz = Hazelcast.newHazelcastInstance(config(c));
        hz.getLifecycleService().addLifecycleListener(e -> {
            if (e.getState() != LifecycleEvent.LifecycleState.STARTED) {
                LOG.info("hazelcast lifecycle {}", e.getState());
            }
        });
        hz.getCluster().addMembershipListener(new com.hazelcast.cluster.MembershipListener() {
            @Override
            public void memberAdded(com.hazelcast.cluster.MembershipEvent e) {
                LOG.info("cluster member joined: {} (members now {})", describe(e.getMember()), e.getMembers().size());
            }

            @Override
            public void memberRemoved(com.hazelcast.cluster.MembershipEvent e) {
                LOG.warn("cluster member left: {} (members now {})", describe(e.getMember()), e.getMembers().size());
            }
        });
        LOG.info("hazelcast member {} in cluster '{}' with {} member(s), {} backup(s) per map",
                hz.getCluster().getLocalMember().getAddress(), c.clusterName(), hz.getCluster().getMembers().size(),
                c.hzBackupCount());
        return hz;
    }

    /** One entry per member, for /status and logs. */
    public static List<Map<String, Object>> members(HazelcastInstance hz) {
        List<Map<String, Object>> out = new ArrayList<>();
        Member local = hz.getCluster().getLocalMember();
        for (Member m : hz.getCluster().getMembers()) {
            Map<String, Object> e = new LinkedHashMap<>();
            e.put("address", m.getAddress().toString());
            e.put("node_id", m.getAttribute(ATTR_NODE));
            e.put("worker_id", m.getAttribute(ATTR_WORKER));
            e.put("roles", m.getAttribute(ATTR_ROLES));
            e.put("http", m.getAttribute(ATTR_HTTP));
            e.put("local", m.equals(local));
            out.add(e);
        }
        return out;
    }

    static String describe(Member m) {
        return m.getAttribute(ATTR_NODE) + "/" + m.getAttribute(ATTR_WORKER) + " " + m.getAddress()
                + " roles=" + m.getAttribute(ATTR_ROLES);
    }
}
