package example;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

/** Генерация тестовых данных: msg_id, ИНН ФЛ, ФИО по роду. Справочники грузятся один раз. */
public final class PersonData {

    private static final List<String[]> SURNAMES = pairs("data/surnames.csv");
    private static final List<String[]> PATRONYMICS = pairs("data/patronymics.csv");
    private static final List<String> MALE_NAMES = lines("data/male_names.txt");
    private static final List<String> FEMALE_NAMES = lines("data/female_names.txt");

    private static final int[] W11 = {7, 2, 4, 10, 3, 5, 9, 4, 6, 8};
    private static final int[] W12 = {3, 7, 2, 4, 10, 3, 5, 9, 4, 6, 8};

    private PersonData() { }

    /** Одна запись для feeder'а: каждый вызов — новый человек. */
    public static Map<String, Object> next() {
        return Map.of(
                "msg_id", UUID.randomUUID().toString(),
                "inn", inn(),
                "full_name", fullName());
    }

    static String fullName() {
        ThreadLocalRandom rnd = ThreadLocalRandom.current();
        int g = rnd.nextBoolean() ? 0 : 1;                      // 0 — мужской, 1 — женский
        String surname = SURNAMES.get(rnd.nextInt(SURNAMES.size()))[g];
        List<String> names = g == 0 ? MALE_NAMES : FEMALE_NAMES;
        String name = names.get(rnd.nextInt(names.size()));
        String patronymic = PATRONYMICS.get(rnd.nextInt(PATRONYMICS.size()))[g];
        return surname + " " + name + " " + patronymic;
    }

    static String inn() {
        ThreadLocalRandom rnd = ThreadLocalRandom.current();
        int[] d = new int[12];
        int region = rnd.nextInt(1, 100), inspection = rnd.nextInt(1, 100);
        d[0] = region / 10; d[1] = region % 10;
        d[2] = inspection / 10; d[3] = inspection % 10;
        for (int i = 4; i < 10; i++) d[i] = rnd.nextInt(10);
        d[10] = checksum(d, W11);
        d[11] = checksum(d, W12);
        StringBuilder sb = new StringBuilder(12);
        for (int x : d) sb.append(x);
        return sb.toString();
    }

    private static int checksum(int[] d, int[] w) {
        int s = 0;
        for (int i = 0; i < w.length; i++) s += w[i] * d[i];
        return s % 11 % 10;
    }

    private static List<String> lines(String resource) {
        try (var in = PersonData.class.getClassLoader().getResourceAsStream(resource);
             var reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
            return reader.lines().map(String::trim)
                    .filter(s -> !s.isEmpty() && !s.startsWith("male;"))
                    .toList();
        } catch (Exception e) {
            throw new IllegalStateException("Не удалось прочитать " + resource, e);
        }
    }

    private static List<String[]> pairs(String resource) {
        return lines(resource).stream().map(s -> s.split(";")).toList();
    }
}