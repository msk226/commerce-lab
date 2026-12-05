package lab.commerce.order;

import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = "lab.t2.contention=pessimistic")
class PessimisticOrderScenariosTest extends OrderScenariosTest {
}
