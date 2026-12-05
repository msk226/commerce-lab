package lab.commerce.productmeta;

import java.time.Duration;
import lab.commerce.productmeta.product.read.cache.RedisCircuit;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import static org.assertj.core.api.Assertions.assertThat;

// 서킷 브레이커. 다른 테스트와 나눠 쓰는 Redis를 멈출 수 없어서 이 테스트만의 Redis를 띄운다.
// 컨테이너를 멈췄다 켜면 포트가 바뀌므로 일시 정지(pause)로 Redis가 응답하지 않는 상황을 만든다.
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"lab.t1.product-cache=local-redis", "lab.t1.redis-circuit=on", "lab.t1.cache-error-log=brief"})
class RedisCircuitScenariosTest extends ApiTestSupport {
    static final GenericContainer<?> REDIS = new GenericContainer<>("redis:7.4").withExposedPorts(6379);
    static { REDIS.start(); }

    @DynamicPropertySource
    static void redis(DynamicPropertyRegistry registry) {
        registry.add("spring.data.redis.host", REDIS::getHost);
        registry.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
    }

    @Autowired RedisCircuit circuit;

    @AfterEach void resume() {
        if (Boolean.TRUE.equals(REDIS.getDockerClient().inspectContainerCmd(REDIS.getContainerId()).exec().getState().getPaused())) {
            REDIS.getDockerClient().unpauseContainerCmd(REDIS.getContainerId()).exec();
        }
    }

    @Test @DisplayName("0027 Redis가 멈추면 서킷이 열려 바로 DB로 가고, 돌아오면 닫힌다")
    void opensAndCloses() throws Exception {
        REDIS.getDockerClient().pauseContainerCmd(REDIS.getContainerId()).exec();
        for (int i = 0; i < 120; i++) {
            Result result = get("/products/" + (900000 + i));
            assertThat(result.status()).isIn(200, 404);
        }
        assertThat(circuit.state()).isEqualTo("OPEN");
        long start = System.nanoTime();
        assertThat(get("/products/999990").status()).isIn(200, 404);
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofMillis(100));

        REDIS.getDockerClient().unpauseContainerCmd(REDIS.getContainerId()).exec();
        Thread.sleep(5500);
        for (int i = 0; i < 20; i++) { get("/products/" + (800000 + i)); }
        assertThat(circuit.state()).isEqualTo("CLOSED");
    }

    @Test @DisplayName("0027 관리 경로가 꺼져 있으면 없다")
    void adminOff() throws Exception {
        assertThat(request("POST", "/lab/refresh/stop", null, null).status()).isEqualTo(404);
    }
}
