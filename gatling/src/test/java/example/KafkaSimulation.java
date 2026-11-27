package example;

import static io.gatling.javaapi.core.CoreDsl.*;

import io.gatling.javaapi.core.*;
import java.util.Iterator;
import java.util.Map;
import java.util.stream.Stream;

public class KafkaSimulation extends Simulation {

    // Бесконечный feeder: каждый пользователь берёт из него новую запись
    private static final Iterator<Map<String, Object>> persons =
            Stream.generate(PersonData::next).iterator();

    private static final ScenarioBuilder scn = scenario("Generate persons")
            .feed(persons)
            .exec(session -> {
                String json = String.format("{\"msg_id\":\"%s\",\"full_name\":\"%s\",\"inn\":\"%s\"}",
                        session.getString("msg_id"), session.getString("full_name"), session.getString("inn"));
                System.out.println(json);
                return session.set("json", json);
            });

    {
        setUp(scn.injectOpen(atOnceUsers(10)));
    }
}