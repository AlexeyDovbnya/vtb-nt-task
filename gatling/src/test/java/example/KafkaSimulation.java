package example;

import static io.gatling.javaapi.core.CoreDsl.*;
import static org.galaxio.gatling.kafka.javaapi.KafkaDsl.*;

import io.gatling.javaapi.core.*;
import java.util.Iterator;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.galaxio.gatling.kafka.javaapi.protocol.KafkaProtocolBuilder;

public class KafkaSimulation extends Simulation {

    // параметры: -Dkafka.bootstrap=... -DstepSec=... -Dp95=...
    private static final String BOOTSTRAP = System.getProperty("kafka.bootstrap", "localhost:9092");
    private static final int STEP_SEC = Integer.getInteger("stepSec", 300);
    private static final int P95_MS = Integer.getInteger("p95", 100);

    private static final Iterator<Map<String, Object>> persons =
            Stream.generate(PersonData::next).iterator();

    private static final KafkaProtocolBuilder kafkaProtocol = kafka().properties(Map.of(
            ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP,
            ProducerConfig.ACKS_CONFIG, "all",
            ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer",
            ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer"));

    private static final ScenarioBuilder scn = scenario("Kafka load")
            .feed(persons)
            .exec(session -> {
                String json = String.format("{\"msg_id\":\"%s\",\"full_name\":\"%s\",\"inn\":\"%s\"}",
                        session.getString("msg_id"),
                        session.getString("full_name"),
                        session.getString("inn"));
                return session.set("json", json);
            })
            .exec(kafka("Kafka send").topic("nt.persons").send("#{msg_id}", "#{json}"));

    {
        setUp(scn.injectOpen(
                constantUsersPerSec(5).during(STEP_SEC),
                constantUsersPerSec(7).during(STEP_SEC),
                constantUsersPerSec(12).during(STEP_SEC),
                constantUsersPerSec(23).during(STEP_SEC)))
                .protocols(kafkaProtocol)
                .assertions(
                        global().failedRequests().count().is(0L),
                        global().responseTime().percentile(95.0).lt(P95_MS),
                        global().responseTime().percentile(99.0).lt(500),
                        global().requestsPerSec().gte(11.5));
    }
}