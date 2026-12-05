package org.flexlb.balance.schedulev2;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import org.flexlb.kvcm.grpc.GetHostCacheStateRequest;
import org.flexlb.kvcm.grpc.GetHostCacheStateResponse;
import org.flexlb.kvcm.grpc.MetaServiceGrpc;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Holds KVCM responses on loopback until the test releases one response or restores the service.
 */
final class SlowPrepareKvcm extends MetaServiceGrpc.MetaServiceImplBase implements AutoCloseable {
    record Pending(String id, CompletableFuture<Void> reply) {
    }

    final BlockingQueue<Pending> pending = new LinkedBlockingQueue<>();
    final AtomicInteger calls = new AtomicInteger();
    final AtomicInteger peak = new AtomicInteger();
    private final AtomicInteger active = new AtomicInteger();
    private final CompletableFuture<Void> recovered = new CompletableFuture<>();
    private final Server server;
    private final ManagedChannel channel;
    private final MetaServiceGrpc.MetaServiceBlockingStub client;

    SlowPrepareKvcm() throws IOException {
        server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                .directExecutor().addService(this).build().start();
        channel = ManagedChannelBuilder.forAddress("127.0.0.1", server.getPort()).usePlaintext().build();
        client = MetaServiceGrpc.newBlockingStub(channel);
    }

    void query(String id) {
        client.withDeadlineAfter(20, TimeUnit.SECONDS)
                .getHostCacheState(GetHostCacheStateRequest.newBuilder().setTraceId(id).build());
    }

    @Override
    public void getHostCacheState(GetHostCacheStateRequest request,
                                  StreamObserver<GetHostCacheStateResponse> observer) {
        calls.incrementAndGet();
        peak.accumulateAndGet(active.incrementAndGet(), Math::max);
        if (recovered.isDone()) {
            respond(observer);
            return;
        }
        var reply = new CompletableFuture<Void>();
        reply.applyToEither(recovered, ignored -> ignored).thenRun(() -> respond(observer));
        pending.add(new Pending(request.getTraceId(), reply));
    }

    private void respond(StreamObserver<GetHostCacheStateResponse> observer) {
        active.decrementAndGet();
        observer.onNext(GetHostCacheStateResponse.getDefaultInstance());
        observer.onCompleted();
    }

    void recover() {
        recovered.complete(null);
    }

    @Override
    public void close() throws InterruptedException {
        recover();
        channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
    }
}
