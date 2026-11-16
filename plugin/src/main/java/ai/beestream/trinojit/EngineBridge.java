package ai.beestream.trinojit;

import io.trino.spi.TrinoException;

import java.util.Map;
import java.util.function.Function;

import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;

/**
 * The device engine, which lives on the server's class path next to TornadoVM: a plugin's class
 * loader cannot see TornadoVM, so the engine is loaded from the system class loader and called
 * through a JDK interface, in JDK types.
 */
final class EngineBridge {

    static final String ENGINE = "ai.beestream.trinojit.engine.EngineService";

    private static volatile Function<Map<String, Object>, Map<String, Object>> engine;

    @SuppressWarnings("unchecked")
    static Function<Map<String, Object>, Map<String, Object>> engine() {
        if (engine == null) {
            synchronized (EngineBridge.class) {
                if (engine == null) {
                    try {
                        // With plugin.shared-packages naming TornadoVM's packages, the engine ships in
                        // the plugin and loads here; otherwise it is on the server's class path.
                        Class<?> type;
                        try {
                            type = Class.forName(ENGINE, true, EngineBridge.class.getClassLoader());
                        } catch (ClassNotFoundException notInPlugin) {
                            type = Class.forName(ENGINE, true, ClassLoader.getSystemClassLoader());
                        }
                        engine = (Function<Map<String, Object>, Map<String, Object>>) type.getConstructor().newInstance();
                    } catch (ReflectiveOperationException | LinkageError e) {
                        throw new TrinoException(GENERIC_INTERNAL_ERROR,
                                "The trino-jit engine is not on the server's class path, or TornadoVM is not on its module path", e);
                    }
                }
            }
        }
        return engine;
    }

    private EngineBridge() {}
}
