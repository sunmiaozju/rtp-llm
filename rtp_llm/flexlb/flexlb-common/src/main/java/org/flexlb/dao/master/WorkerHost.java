package org.flexlb.dao.master;

import lombok.AccessLevel;
import lombok.Getter;

/**
 * WorkerHost - Worker node host information
 * Unified host information representation for service discovery and worker management
 *
 * @author saichen.sm
 * @since 2025/4/24
 */
@Getter
public class WorkerHost {

    /**
     * Host IP address
     */
    private final String ip;
    /**
     * HTTP port
     */
    private final int httpPort;
    /**
     * gRPC port (typically httpPort + 1)
     */
    private final int grpcPort;
    /**
     * C++ HTTP service port
     */
    private final int httpServerPort;
    /** Per-engine gRPC port for worker control RPCs. */
    private final int workerStatusPort;
    /** Logical engine index behind the shared frontend. */
    private final int engineIndex;
    /** Expected number of logical engines for this physical frontend. */
    private final int multiEngineNum;
    private final boolean pp0RoutingEnabled;
    @Getter(AccessLevel.NONE)
    private final WorkerIdentity workerIdentity;
    /**
     * Data center/site information
     */
    private final String site;
    /**
     * Worker group name
     */
    private final String group;
    /** Deployment name reported by service discovery. */
    private final String deploymentName;
    private final String sourceEndpointAddress;

    public WorkerHost(String ip,
                      int httpPort,
                      int grpcPort,
                      int httpServerPort,
                      int workerStatusPort,
                      String site,
                      String group,
                      String deploymentName,
                      int engineIndex,
                      int multiEngineNum,
                      boolean pp0RoutingEnabled,
                      String sourceEndpointAddress) {
        this.ip = ip;
        this.httpPort = httpPort;
        this.grpcPort = grpcPort;
        this.httpServerPort = httpServerPort;
        this.workerStatusPort = workerStatusPort;
        this.engineIndex = engineIndex;
        this.multiEngineNum = multiEngineNum;
        this.pp0RoutingEnabled = pp0RoutingEnabled;
        this.workerIdentity = new WorkerIdentity(ip, httpPort, engineIndex);
        this.site = site != null ? site : "";
        this.group = group != null ? group : "";
        this.deploymentName = deploymentName != null ? deploymentName : "";
        this.sourceEndpointAddress = sourceEndpointAddress;
    }

    /**
     * Get the physical frontend address.
     *
     * @return physical address in {@code ip:port} format, without an engine index
     */
    public String getIpPort() {
        return workerIdentity.getPhysicalIpPort();
    }

    /** Returns the physical frontend address in {@code ip:port} format. */
    public String getPhysicalIpPort() {
        return workerIdentity.getPhysicalIpPort();
    }

    /**
     * Returns the logical worker identity in {@code ip:port@engineIndex} format. The index
     * identifies one independently routable engine behind the physical frontend.
     */
    public String getLogicalIpPort() {
        return workerIdentity.getLogicalIpPort();
    }

    /**
     * Get main port (typically HTTP port)
     *
     * @return Main port number
     */
    public int getPort() {
        return httpPort;
    }

    /**
     * Create WorkerHost instance
     *
     * @param ip   Host IP address
     * @param port Host port
     * @return WorkerHost instance
     */
    public static WorkerHost of(String ip, int port) {
        return of(ip, port, "", "");
    }

    /** Create a discovered host while preserving the site reported by the discovery service. */
    public static WorkerHost of(String ip, int port, String site) {
        return of(ip, port, site, "");
    }

    public static WorkerHost of(String ip, int port, String site, String deploymentName) {
        return new WorkerHost(ip, port, port + 1, port + 5, port + 1, site, "", deploymentName, 0, 1, false, null);
    }

}
