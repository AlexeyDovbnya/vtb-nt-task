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

    // Бесконечный feeder: каждый пользователь берёт из него новую запись (msg_id, inn, full_name)
    private static final Iterator<Map<String, Object>> persons =
            Stream.generate(PersonData::next).iterator();

    // Протокол: настройки продюсера Kafka (аналог создания продюсера в setUp в JMeter)
    private static final KafkaProtocolBuilder kafkaProtocol = kafka()
            .properties(Map.of(
                    ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092",
                    ProducerConfig.ACKS_CONFIG, "all",
                    ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer",
                    ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer"));

    // Сценарий одного виртуального пользователя: взять данные, собрать JSON, отправить в Kafka
    private static final ScenarioBuilder scn = scenario("Kafka load")
            .feed(persons)
            .exec(session -> {
                String json = String.format("{\"msg_id\":\"%s\",\"full_name\":\"%s\",\"inn\":\"%s\"}",
                        session.getString("msg_id"), session.getString("full_name"), session.getString("inn"));
                return session.set("json", json);
            })
            .exec(kafka("Kafka send").topic("nt.persons").send("#{msg_id}", "#{json}"));

    {
        setUp(scn.injectOpen(
                constantUsersPerSec(5).during(300),
                constantUsersPerSec(7).during(300),
                constantUsersPerSec(12).during(300),
                constantUsersPerSec(23).during(300)
        )).protocols(kafkaProtocol);
    }
}