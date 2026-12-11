import java.net.InetSocketAddress;
import java.nio.channels.ServerSocketChannel;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import software.amazon.dynamodb.services.local.main.ServerRunner;
import software.amazon.dynamodb.services.local.server.DynamoDBProxyServer;

// Adapt only the pinned test emulator; never start its default wildcard socket.
// 仅适配固定版本的测试模拟器，不启动其默认的通配监听。
class Loopback {
    public static void main(String[] args) throws Exception {
        if (args.length != 0) {
            throw new IllegalArgumentException("unexpected arguments");
        }
        var proxy = ServerRunner.createServerFromCommandLineArgs(new String[]{
            "-inMemory", "-sharedDb", "-disableTelemetry", "-port", "8000"
        });
        var field = DynamoDBProxyServer.class.getDeclaredField("server");
        if (proxy.getClass() != DynamoDBProxyServer.class || field.getType() != Server.class ||
                !field.trySetAccessible() || !(field.get(proxy) instanceof Server server) ||
                !server.isStopped() || server.getHandler() == null ||
                server.getConnectors().length != 1 ||
                !(server.getConnectors()[0] instanceof ServerConnector connector) ||
                connector.isOpen()) {
            throw new IllegalStateException("unsupported stopped DynamoDB Local connector");
        }
        connector.setHost("127.0.0.1");
        connector.setPort(0);
        if (!"127.0.0.1".equals(connector.getHost()) || connector.getPort() != 0) {
            throw new IllegalStateException("cannot set a loopback-only ephemeral listener");
        }

        // Start the existing official DynamoDB handler using its guarded connector.
        // 使用受限连接器启动模拟器中现有的官方 DynamoDB 处理器。
        server.setStopAtShutdown(true);
        try {
            server.start();
            if (!(connector.getTransport() instanceof ServerSocketChannel socket) ||
                    !(socket.getLocalAddress() instanceof InetSocketAddress bound) ||
                    !"127.0.0.1".equals(bound.getAddress().getHostAddress()) || bound.getPort() <= 0) {
                throw new IllegalStateException("unexpected listening interface");
            }
            System.out.println("NEXVOX_DYNAMO_LOCAL_PORT=" + bound.getPort());
            server.join();
        } finally {
            server.stop();
        }
    }
}
